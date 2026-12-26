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

constexpr const char* kEncDictU8Sym = "tinylamb_enc_dict_filter_u8";
constexpr const char* kEncDictU16U32Sym = "tinylamb_enc_dict_filter_u16_u32";
constexpr const char* kEncDictProbeSym = "tinylamb_enc_dict_probe";
constexpr const char* kEncFlUnpackSym = "tinylamb_enc_forbp_unpack_fl";
constexpr const char* kEncRowRefSym = "tinylamb_enc_rowref_gather";
constexpr const char* kEncStageSym = "tinylamb_encoded_stage";

struct EncStageCacheKey {
  LambScalar program;
  vector<StageProgram::EncodedReadSpec> specs;
  bool is_filter{false};
  uint8_t tier_opt{0};
  bool wp_all_unchecked{false};
  string guard_bits;
  bool operator==(const EncStageCacheKey&) const = default;
};

void BuildEncodedGuardKey(const LambScalar& program, bool is_filter,
                          jit_detail::JitCompileTier tier,
                          const StageInputGuards* guards, string* guard_bits,
                          bool* wp_all_unchecked) {
  guard_bits->clear();
  *wp_all_unchecked = false;
  if (guards == nullptr || tier == jit_detail::JitCompileTier::kTierD) return;
  const StageWpGuard wp = ComputeStageWpGuard(program);
  const bool wp_ok = wp.covers_all_checks && wp.SatisfiedBy(*guards) &&
                     (!wp.slots.empty() || !wp.frame_slots.empty() ||
                      !wp.param_guards.empty());
  auto pack = [](const StageOptResult& r, bool promote_wp) {
    string out;
    out.reserve(r.facts.size() + 1U);
    for (const auto& f : r.facts) {
      const uint8_t nb =
          (f.range_strength != FactStrength::kNone &&
           f.narrow_signed_bits > 0 && f.narrow_signed_bits <= 32)
              ? static_cast<uint8_t>(
                    f.narrow_signed_bits <= 8U
                        ? 3U
                        : (f.narrow_signed_bits <= 16U ? 2U : 1U))
              : uint8_t{0};
      const uint8_t b = static_cast<uint8_t>(
          ((promote_wp || f.unchecked != FactStrength::kNone) ? 1U : 0U) |
          ((promote_wp || f.date_range_check_free != FactStrength::kNone)
               ? 2U
               : 0U) |
          (f.bool_canonical != FactStrength::kNone ? 4U : 0U) |
          ((f.error_state == ErrorState::kNever &&
            f.error_strength != FactStrength::kNone)
               ? 8U
               : 0U) |
          (nb << 4U));
      out.push_back(static_cast<char>(b));
    }
    out.push_back(static_cast<char>((promote_wp || r.all_unchecked) ? 1U : 0U));
    return out;
  };
  const StageOptOptions opts{.root_true_only = is_filter};
  const string base = pack(AnalyzeLambScalar(program, opts), false);
  string cand = pack(AnalyzeLambScalar(program, opts, *guards), wp_ok);
  if (cand != base || wp_ok) {
    *guard_bits = std::move(cand);
    *wp_all_unchecked = wp_ok;
  }
}

uint64_t HashEncodedProgram(const LambScalar& prog) noexcept {
  uint64_t h = SplitMix64Finalizer((uint64_t{prog.num_inputs} << 32U) ^
                                   uint64_t{prog.code.size()} ^
                                   (uint64_t{prog.num_frame_slots} << 16U));
  for (const auto& inst : prog.code) {
    const uint64_t w0 = static_cast<uint64_t>(inst.kind) |
                        (static_cast<uint64_t>(inst.op) << 8U) |
                        (static_cast<uint64_t>(inst.unary) << 16U) |
                        (static_cast<uint64_t>(inst.type) << 24U) |
                        (static_cast<uint64_t>(inst.lhs) << 32U);
    h = SplitMix64Finalizer(h ^ w0);
    h = SplitMix64Finalizer(h ^ static_cast<uint64_t>(inst.rhs));
  }
  for (const int64_t w : prog.imm_words) {
    h = SplitMix64Finalizer(h ^ static_cast<uint64_t>(w));
  }
  for (const uint32_t e : prog.extra_operands) {
    h = SplitMix64Finalizer(h ^ static_cast<uint64_t>(e));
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
      h = SplitMix64Finalizer(
          h ^ static_cast<uint64_t>(std::hash<string_view>{}(k.guard_bits)));
    }
    for (const auto& s : k.specs) {
      const uint64_t pack = static_cast<uint64_t>(s.kind) |
                            (static_cast<uint64_t>(s.width_spec) << 8U) |
                            (static_cast<uint64_t>(s.is_f64) << 16U) |
                            (static_cast<uint64_t>(s.is_slice) << 17U) |
                            (static_cast<uint64_t>(s.is_unsigned) << 18U) |
                            (static_cast<uint64_t>(s.fastlanes) << 19U) |
                            (static_cast<uint64_t>(s.msb_first) << 20U) |
                            (static_cast<uint64_t>(s.has_nulls) << 21U) |
                            (static_cast<uint64_t>(s.const_is_null) << 22U) |
                            (static_cast<uint64_t>(s.unit_stride) << 23U) |
                            (static_cast<uint64_t>(s.zero_first_row) << 24U);
      h = SplitMix64Finalizer(h ^ (pack + 0x9e3779b97f4a7c15ULL));
    }
    return static_cast<size_t>(h);
  }
};

using EncStageCache =
    jit_detail::SingleflightJitCache<EncStageCacheKey, CompiledModPtr,
                                     EncStageCacheKeyHash>;
EncStageCache& EncodedStageJitCache() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const cache = new EncStageCache(256, size_t{16} << 20);
  return *cache;
}

bool ValidateEncodedProgram(
    const LambScalar& prog,
    span<const StageProgram::EncodedReadSpec> specs) noexcept {
  if (!prog.Valid() || !prog.outputs.empty() ||
      specs.size() != prog.num_inputs || prog.code.size() > 128U ||
      prog.num_inputs > 32U || prog.num_frame_slots > 64U) {
    return false;
  }
  for (const auto& s : specs) {
    if (s.is_slice || s.is_unsigned) return false;
  }
  for (size_t i = 0; i < prog.code.size(); ++i) {
    const auto& inst = prog.code[i];
    using K = LambScalar::Kind;
    if (inst.kind == K::kMask) {
      if (inst.GetMaskOp() == LambScalar::MaskOp::kOnError) return false;
      continue;
    }
    if (inst.type != ValueType::kInt64 && inst.type != ValueType::kDate &&
        inst.type != ValueType::kTime && inst.type != ValueType::kDouble) {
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
        break;
      case K::kInRange:
        if (inst.rhs + 1U >= prog.extra_operands.size()) return false;
        break;
      case K::kSelect: {
        if (inst.rhs + 1U >= prog.extra_operands.size()) return false;
        if (inst.type != ValueType::kDouble &&
            (prog.code[prog.SelectThen(i)].type == ValueType::kDouble ||
             prog.code[prog.SelectElse(i)].type == ValueType::kDouble)) {
          return false;
        }
        break;
      }
      case K::kNullIf:
        if (inst.type != ValueType::kDouble &&
            prog.code[inst.lhs].type == ValueType::kDouble) {
          return false;
        }
        break;
      case K::kCoalesce:
        if (inst.type != ValueType::kDouble &&
            (prog.code[inst.lhs].type == ValueType::kDouble ||
             prog.code[inst.rhs].type == ValueType::kDouble)) {
          return false;
        }
        break;
      case K::kCast:
        break;
      case K::kUnary:
        if ((inst.unary == UnaryOperation::kBitwiseNot ||
             inst.unary == UnaryOperation::kNot) &&
            (inst.type == ValueType::kDouble ||
             prog.code[inst.lhs].type == ValueType::kDouble)) {
          return false;
        }
        if (inst.type == ValueType::kDate &&
            inst.unary == UnaryOperation::kMinus) {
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
                (inst.type == ValueType::kDouble ||
                 prog.code[inst.lhs].type == ValueType::kDouble ||
                 prog.code[inst.rhs].type == ValueType::kDouble)) {
              return false;
            }
            if (inst.op == BO::kXor &&
                (inst.type == ValueType::kDouble ||
                 prog.code[inst.lhs].type == ValueType::kDouble ||
                 prog.code[inst.rhs].type == ValueType::kDouble)) {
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
namespace jit_detail {
bool CodegenBuilder::EmitEncodedCodecKernel(JitEncodedCodecStage::Kernel kernel,
                                            jit_detail::JitCompileTier tier) {
  using CK = JitEncodedCodecStage::Kernel;
  if constexpr (std::endian::native != std::endian::little) {
    return false;
  }
  const auto feats_opt = jit_detail::TryGetHostTargetFeaturesLE();
  const string_view feats = feats_opt ? string_view(*feats_opt) : string_view{};
  auto lanes_of = [&](unsigned bits) -> unsigned {
    if (!feats_opt) return 1U;
    if (bits == 8U) return jit_detail::SimdLaneWidth8(feats);
    if (bits == 64U) return jit_detail::SimdLaneWidth64(feats);
    return jit_detail::SimdLaneWidthForBits(feats, static_cast<uint8_t>(bits));
  };
  LFn* fn = nullptr;
  auto field = [&](auto m) { return DescField(fn->getArg(0), m); };
  // Physical row of lane `i` and whether it is NULL; `sel` and `null_bm` may be
  // null pointers.
  auto row_at = [&](Val* sel, Val* i) -> Val* {
    return u.IfElse(
        u.b.CreateIsNull(sel), "ec.sel", [&]() -> Val* { return i; },
        [&]() -> Val* {
          return u.Z64(u.LoadAt(u.i32, sel, i, alignof(uint32_t), true));
        });
  };
  auto bit_or_absent = [&](Val* bm, Val* row) {
    return EmitLaneNulls(1U, bm, row, /*maybe_absent=*/true);
  };
  auto null_at = [&](Val* null_bm, Val* row) -> Val* {
    return u.IfElse(
        u.Eq(row, u.I64(uint64_t{kNullRowIndex})), "ec.nr",
        [&]() -> Val* { return BTrue(u); },
        [&]() -> Val* { return bit_or_absent(null_bm, row); });
  };
  auto code_at = [&](unsigned bits, Val* codes, Val* row) {
    return u.Z64(u.LoadAt(u.b.getIntNTy(bits), codes, row, bits / 8U, true));
  };
  // One arm per code width, selected by the descriptor's `code_bytes`; `emit`
  // returns the arm's result.
  BB* corrupt = nullptr;
  auto require = [&](Val* ok) {
    BB* next = u.BB(fn, "ec.ok");
    CBr(u, ok, next, corrupt, u.LikelyWeights());
    SetIP(u, next);
  };
  auto for_code_widths = [&](Val* code_bytes, span<const unsigned> widths,
                             auto&& emit) {
    if (widths.size() == 1U) {
      Ret(u, emit(widths[0]));
    } else {
      auto* sw = u.b.CreateSwitch(code_bytes, corrupt,
                                  static_cast<unsigned>(widths.size()));
      for (const unsigned bits : widths) {
        BB* arm = u.BB(fn, "ec.arm" + std::to_string(bits));
        sw->addCase(u.b.getInt64(bits / 8U), arm);
        SetIP(u, arm);
        Ret(u, emit(bits));
      }
    }
    SetIP(u, corrupt);
    Ret(u, u.I64(SIZE_MAX));
  };

  // 1/2. Dictionary filters: rows whose code's bit is set in `bitset`. An
  // out-of-dictionary code of a non-NULL row fails the whole batch.
  if (kernel == CK::kDictFilterU8 || kernel == CK::kDictFilterU16U32) {
    using Desc = EncDictFilterDesc;
    const bool is_u8 = kernel == CK::kDictFilterU8;
    fn = OpenDescFn(u.i64, is_u8 ? kEncDictU8Sym : kEncDictU16U32Sym,
                    sizeof(Desc), tier);
    corrupt = u.BB(fn, "ec.bad");
    Val* codes = field(&Desc::codes);
    Val* null_bm = field(&Desc::null_bm);
    Val* sel = field(&Desc::sel);
    Val* bitset = field(&Desc::bitset);
    Val* dict_size = field(&Desc::dict_size);
    Val* count = field(&Desc::count);
    Val* out_rows = field(&Desc::out_rows);
    auto test_bit = [&](Val* code) {
      Val* byte =
          u.Z64(u.LoadAt(u.i8, bitset, u.LShr(code, u.I64(3)), 1, true));
      return u.Ne(u.And(u.LShr(byte, u.And(code, u.I64(7))), u.I64(1)),
                  u.I64(0));
    };
    auto rows = [&](unsigned bits, Val* from, Val* n0, const char* tag) {
      return EmitLoopRegion<1U>(
          fn, from, count, {n0}, tag,
          [&](Val* i, const auto& st) -> vector<Val*> {
            Val* row = row_at(sel, i);
            Val* keep = u.IfElse(
                null_at(null_bm, row), "ec.n",
                [&]() -> Val* { return BFalse(u); },
                [&]() -> Val* {
                  Val* code = code_at(bits, codes, row);
                  require(u.Ult(code, dict_size));
                  return test_bit(code);
                });
            return {EmitAppendRows(u, fn, keep, i, out_rows, st[0], 1U, feats)};
          })[0];
    };
    // `<W x i8>` hits through a 256-bit lookup table held in registers.
    auto lut_hits = [&](unsigned w) {
      auto* v16 = llvm::FixedVectorType::get(u.i8, 16);
      std::vector<int> repeat;
      for (unsigned j = 0; j < w; ++j)
        repeat.push_back(static_cast<int>(j & 15U));
      auto widen = [&](Val* v) {
        return u.b.CreateShuffleVector(v, v, repeat);
      };
      const std::array<uint8_t, 16> kPow2{1, 2, 4, 8, 16, 32, 64, 128,
                                          1, 2, 4, 8, 16, 32, 64, 128};
      auto half = [&](uint64_t off) {
        return widen(u.b.CreateAlignedLoad(
            v16, u.b.CreateInBoundsGEP(u.i8, bitset, u.I64(off)),
            llvm::Align(1)));
      };
      return [&, w, lo = half(0), hi = half(16),
              pow2 = widen(llvm::ConstantDataVector::get(*u.ctx, kPow2))](
                 Val* code) -> Val* {
        Val* byte = u.LShr(code, LaneC(code, 3));
        Val* in_hi = u.Sub(byte, LaneC(byte, 16));
        Val* in_lo = byte;
#if defined(__x86_64__) || defined(_M_X64)
        // pshufb zeroes lanes with the top bit set instead of index >= 16.
        in_lo = u.Sel(u.Ult(byte, LaneC(byte, 16)), byte, LaneC(byte, 0x80));
#endif
        auto lut = [&](Val* table, Val* index) {
          return u.TryEmitSimdByteLutVec(table, index, w, feats);
        };
        Val* bits = u.And(u.Or(lut(lo, in_lo), lut(hi, in_hi)),
                          lut(pow2, u.And(code, LaneC(code, 7))));
        return u.Ne(bits, LaneC(bits, 0));
      };
    };
    static constexpr std::array<unsigned, 1> kU8{8};
    static constexpr std::array<unsigned, 2> kWide{16, 32};
    for_code_widths(
        is_u8 ? nullptr : field(&Desc::code_bytes),
        is_u8 ? span<const unsigned>(kU8) : span<const unsigned>(kWide),
        [&](unsigned bits) -> Val* {
          const unsigned w = lanes_of(bits);
          if (w < 4U || (is_u8 && w < 16U))
            return rows(bits, u.I64(0), u.I64(0), "ec.t");
          // Dense lanes check one group's codes at once; a selection, and any
          // dictionary the lane type cannot bound, goes row by row.
          Ty* lane = u.b.getIntNTy(bits);
          Val* last = u.Sub(dict_size, u.I64(1));
          Val* vectorizable =
              u.And(u.b.CreateIsNull(sel),
                    u.Ule(last, u.I64((uint64_t{1} << bits) - 1U)));
          Val* vec_end = u.Sel(
              vectorizable, u.And(count, u.I64(~uint64_t{w - 1U})), u.I64(0));
          Val* limit = u.b.CreateVectorSplat(w, u.b.CreateTrunc(last, lane));
          auto body = [&](auto&& append) {
            return EmitLoopRegion(
                w, fn, u.I64(0), vec_end, {u.I64(0)}, "ec.v",
                [&](Val* i, const auto& st) -> vector<Val*> {
                  Val* code = EmitLaneLoad(w, lane, codes, i);
                  Val* valid = u.Not(EmitLaneNulls(w, null_bm, i,
                                                   /*maybe_absent=*/true));
                  require(u.Not(u.b.CreateOrReduce(
                      u.And(valid, u.b.CreateICmpUGT(code, limit)))));
                  return {append(i, code, valid, st[0])};
                })[0];
          };
          Val* n = nullptr;
          if (is_u8) {
            const auto hits = lut_hits(w);
            n = body([&](Val* i, Val* code, Val* valid, Val* n0) {
              return EmitAppendRows(u, fn, u.And(hits(code), valid), i,
                                    out_rows, n0, w, feats);
            });
          } else {
            n = body([&](Val* i, Val* code, Val* valid, Val* n0) {
              Val* safe = u.Sel(valid, code, LaneC(code, 0));
              for (unsigned k = 0; k < w; ++k) {
                Val* hit =
                    test_bit(u.Z64(u.b.CreateExtractElement(safe, u.I64(k))));
                n0 = EmitAppendRows(
                    u, fn,
                    u.And(hit, u.b.CreateExtractElement(valid, u.I64(k))),
                    u.Add(i, u.I64(k)), out_rows, n0, 1U, feats);
              }
              return n0;
            });
          }
          return rows(bits, vec_end, n, "ec.t");
        });
    return true;
  }

  // 3. tinylamb_enc_dict_probe: schedule-early dict-code join probe.
  if (kernel == CK::kDictProbe) {
    using Desc = EncDictProbeDesc;
    fn = OpenDescFn(u.i64, kEncDictProbeSym, sizeof(Desc), tier);
    corrupt = u.BB(fn, "ec.bad");
    Val* codes = field(&Desc::codes);
    Val* null_bm = field(&Desc::null_bm);
    Val* sel = field(&Desc::sel);
    Val* remap = field(&Desc::remap);
    Val* dict_size = field(&Desc::p_dict_size);
    Val* heads = field(&Desc::heads);
    Val* heads_size = field(&Desc::heads_size);
    Val* begin = field(&Desc::begin);
    Val* end = field(&Desc::end);
    Val* anti = u.Ne(field(&Desc::invert_anti), u.I64(0));
    Val* out_probe = field(&Desc::out_probe);
    Val* out_head = field(&Desc::out_head);
    Val* nil = u.I32(UINT32_MAX);
    static constexpr std::array<unsigned, 3> kWidths{8, 16, 32};
    for_code_widths(
        field(&Desc::code_bytes), kWidths, [&](unsigned bits) -> Val* {
          return EmitLoopRegion<1U>(
              fn, begin, end, {u.I64(0)}, "edp",
              [&](Val* r, const auto& st) -> vector<Val*> {
                Val* row = row_at(sel, r);
                Val* head = u.IfElse(
                    null_at(null_bm, row), "edp.n",
                    [&]() -> Val* { return nil; },
                    [&]() -> Val* {
                      Val* code = code_at(bits, codes, row);
                      require(u.Ult(code, dict_size));
                      Val* build = u.IfElse(
                          u.b.CreateIsNull(remap), "edp.rm",
                          [&]() -> Val* { return code; },
                          [&]() -> Val* { return code_at(32U, remap, code); });
                      return u.IfElse(
                          u.Ult(build, heads_size), "edp.h",
                          [&]() -> Val* {
                            return u.LoadAt(u.i32, heads, build,
                                            alignof(uint32_t), true);
                          },
                          [&]() -> Val* { return nil; });
                    });
                return {EmitAppendPair(fn, u.Ne(u.Ne(head, nil), anti), u.i32,
                                       r, out_probe, head, out_head,
                                       /*build_optional=*/true, st[0])};
              })[0];
        });
    return true;
  }

  // 4. tinylamb_enc_forbp_unpack_fl: FastLanes 1024-value SIMD FOR unpack.
  if (kernel == CK::kForBpUnpackFl) {
    using Desc = EncFlUnpackDesc;
    fn = OpenDescFn(u.void_ty, kEncFlUnpackSym, sizeof(Desc), tier);
    Val* packed = field(&Desc::packed);
    Val* bits = field(&Desc::bit_width);
    Val* first = field(&Desc::first_row);
    Val* base = field(&Desc::base_u);
    Val* stride = field(&Desc::stride);
    Val* count = field(&Desc::count);
    Val* out_vals = field(&Desc::out_vals);
    const unsigned w = lanes_of(64U);
    BB* done = u.BB(fn, "efl.done");
    // `codes(width, row)`; transposed layouts read W contiguous lanes only from
    // a W-aligned row.
    auto unpack = [&](Val* cond, bool transposed, auto&& codes) {
      BB* here = u.BB(fn, "efl.do");
      BB* next = u.BB(fn, "efl.else");
      CBr(u, cond, here, next);
      SetIP(u, here);
      auto loop = [&](unsigned width, Val* from, Val* to, const char* tag) {
        EmitLoopRegion(width, fn, from, to, {}, tag,
                       [&](Val* i, const auto&) -> vector<Val*> {
                         auto splat = [&](Val* v) {
                           return width > 1U ? u.b.CreateVectorSplat(width, v)
                                             : v;
                         };
                         Val* code = codes(width, u.Add(first, i));
                         Val* wide = u.b.CreateZExt(code, LaneTy(code, u.i64));
                         u.b.CreateAlignedStore(
                             u.Add(splat(base), u.Mul(wide, splat(stride))),
                             u.b.CreateInBoundsGEP(u.i64, out_vals, i),
                             llvm::Align(alignof(int64_t)));
                         return {};
                       });
      };
      Val* vec_end = u.I64(0);
      if (w > 1U) {
        vec_end = u.And(count, u.I64(~uint64_t{w - 1U}));
        if (transposed) {
          vec_end = u.Sel(u.Eq(u.And(first, u.I64(w - 1U)), u.I64(0)), vec_end,
                          u.I64(0));
        }
        loop(w, u.I64(0), vec_end, "efl.v");
      }
      loop(1U, vec_end, count, "efl.t");
      Br(u, done);
      SetIP(u, next);
    };
    auto aligned = [&](Ty* ty) {
      return [&, ty](unsigned width, Val* row) -> Val* {
        return u.b.CreateAlignedLoad(
            width > 1U ? llvm::FixedVectorType::get(ty, width) : ty,
            u.b.CreateInBoundsGEP(ty, packed, row), llvm::Align(1));
      };
    };
    auto fastlanes = [&](bool small) {
      return [&, small](unsigned width, Val* row) {
        return EmitFastLanesCodes(u, packed, row, bits, small, width);
      };
    };
    unpack(u.Eq(bits, u.I64(0)), false, [&](unsigned width, Val*) -> Val* {
      return width > 1U ? u.b.CreateVectorSplat(width, u.I64(0)) : u.I64(0);
    });
    unpack(u.Ult(bits, u.I64(32)), true, fastlanes(/*small=*/true));
    unpack(u.Eq(bits, u.I64(32)), false, aligned(u.i32));
    unpack(u.Ult(bits, u.I64(64)), true, fastlanes(/*small=*/false));
    unpack(BTrue(u), false, aligned(u.i64));
    Br(u, done);
    SetIP(u, done);
    u.b.CreateRetVoid();
    return true;
  }

  // 5. tinylamb_enc_rowref_gather: schedule-late kRowRef gather.
  if (kernel != CK::kRowRefGather) return false;
  using Desc = EncRowRefGatherDesc;
  fn = OpenDescFn(u.void_ty, kEncRowRefSym, sizeof(Desc), tier);
  Val* refs = field(&Desc::refs);
  Val* ref_nulls = field(&Desc::ref_null_bm);
  Val* active = field(&Desc::active_rows);
  Val* target = field(&Desc::target_data);
  Val* target_nulls = field(&Desc::target_null_bm);
  Val* target_rows = field(&Desc::target_rows);
  Val* out_vals = field(&Desc::out_vals);
  Val* out_nulls = field(&Desc::out_nulls);
  Val* narrow = u.Eq(field(&Desc::ref_bytes), u.I64(4));
  // One NULL word per 64 rows, stored once.
  EmitTiledLoopRegion(
      fn, u.I64(0), field(&Desc::count), /*tile_rows=*/64U, {}, "errg.w",
      [&](Val* first, Val* end, Val*, const auto&) -> vector<Val*> {
        const auto word = EmitLoopRegion<1U>(
            fn, first, end, {u.I64(0)}, "errg",
            [&](Val* i, const auto& st) -> vector<Val*> {
              BB* null_bb = u.BB(fn, "errg.null");
              BB* next = u.BB(fn, "errg.next");
              auto null_if = [&](Val* cond) {
                BB* ok = u.BB(fn, "errg.ok");
                CBr(u, cond, null_bb, ok);
                SetIP(u, ok);
              };
              Val* row = row_at(active, i);
              null_if(null_at(ref_nulls, row));
              Val* ref = u.IfElse(
                  narrow, "errg.sz",
                  [&]() -> Val* { return code_at(32U, refs, row); },
                  [&]() -> Val* { return code_at(64U, refs, row); });
              null_if(u.Or(u.Eq(ref, u.I64(uint64_t{kNullRowIndex})),
                           u.Not(u.Ult(ref, target_rows))));
              null_if(bit_or_absent(target_nulls, ref));
              Val* value = code_at(64U, target, ref);
              BB* value_end = u.b.GetInsertBlock();
              Br(u, next);
              SetIP(u, null_bb);
              Br(u, next);
              SetIP(u, next);
              Val* bits = u.Phi2(u.i64, value, value_end, u.I64(0), null_bb);
              Val* is_null =
                  u.Phi2(u.i64, u.I64(0), value_end, u.I64(1), null_bb);
              u.StoreAt(u.i64, bits, out_vals, i, alignof(uint64_t), true);
              return {u.Or(st[0], u.Shl(is_null, u.And(i, u.I64(63))))};
            });
        BB* store = u.BB(fn, "errg.st");
        BB* stored = u.BB(fn, "errg.std");
        CBr(u, u.b.CreateIsNotNull(out_nulls), store, stored);
        SetIP(u, store);
        u.StoreAt(u.i64, word[0], out_nulls, u.LShr(first, u.I64(6)),
                  alignof(uint64_t), true);
        Br(u, stored);
        SetIP(u, stored);
        return {};
      });
  u.b.CreateRetVoid();
  return true;
}

bool CodegenBuilder::EmitEncodedStage(
    const LambScalar& program,
    span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
    string_view fn_name, jit_detail::JitCompileTier tier,
    const StageInputGuards* guards, bool wp_all_unchecked) {
  if constexpr (std::endian::native != std::endian::little) {
    return false;
  }
  if (!ValidateEncodedProgram(program, read_specs)) return false;
  using EK = StageProgram::EncodedReadKind;

  // The canonical StageProgram of this stage, planned into L5a-sized regions.
  const std::array<const LambScalar*, 1> frames{&program};
  const span<const LambScalar* const> frame_span(frames);
  StageProgram sp = StageProgram::BuildEncoded(
      is_filter ? &program : nullptr,
      is_filter ? span<const LambScalar* const>{} : frame_span, read_specs);
  if (!sp.Valid()) return false;
  PlanStageRegions(sp, frame_span);
  uint32_t tile_rows = TileSizingOptions::kMaxNarrowTileRows;
  for (const auto& r : sp.regions) tile_rows = std::min(tile_rows, r.tile_rows);

  vector<ValueType> input_types(read_specs.size(), ValueType::kInt64);
  for (const auto& inst : program.code) {
    if (inst.kind == LambScalar::Kind::kInput) {
      input_types[inst.lhs] = inst.type;
    }
  }
  vector<CodecDesc> codecs;
  codecs.reserve(read_specs.size());
  for (size_t c = 0; c < read_specs.size(); ++c) {
    codecs.push_back(CodecDescFromReadSpec(read_specs[c], input_types[c]));
  }
  const CodecStagePlan codec_plan =
      PlanCodecStage(program, codecs, /*sink_spills=*/false);
  const bool use_guards = tier != jit_detail::JitCompileTier::kTierD;
  const StageOptOptions enc_opt_opts{.root_true_only = is_filter};
  StageOptResult opt = (use_guards && guards != nullptr)
                           ? AnalyzeLambScalar(program, enc_opt_opts, *guards)
                           : AnalyzeLambScalar(program, enc_opt_opts);
  if (use_guards && wp_all_unchecked) {
    const auto meta = program.Analyze();
    for (size_t i = 0; i < opt.facts.size(); ++i) {
      const auto& inst = program.code[i];
      if (opt.facts[i].unchecked == FactStrength::kNone) {
        opt.facts[i].unchecked = FactStrength::kGuarded;
        if (i < meta.size() && meta[i].IsLive() &&
            (meta[i].MayError() || (inst.kind == LambScalar::Kind::kBinary &&
                                    inst.type == ValueType::kDate))) {
          ++opt.stats.unchecked_guarded;
        }
      }
      if (inst.type == ValueType::kDate &&
          inst.kind == LambScalar::Kind::kBinary &&
          (inst.op == BO::kAdd || inst.op == BO::kSubtract) &&
          opt.facts[i].date_range_check_free == FactStrength::kNone) {
        opt.facts[i].date_range_check_free = FactStrength::kGuarded;
      }
    }
    opt.all_unchecked = true;
  }
  jit_detail::RecordStageOptStats(opt.stats);

  const bool all_const =
      !read_specs.empty() &&
      std::ranges::all_of(read_specs,
                          [](const auto& s) { return s.kind == EK::kConst; }) &&
      !codec_plan.hoist.scopes.empty() &&
      codec_plan.hoist.scopes.back().fiber.kind == IndexFiberKind::kUniform &&
      !codec_plan.hoist.scopes.back().IsRowVarying();
  const bool single_rle =
      read_specs.size() == 1U && read_specs[0].kind == EK::kRle;

  // Instructions of the cone of `root`, in program order.
  auto cone_of = [&](uint32_t root) {
    vector<uint8_t> seen(program.code.size(), 0);
    vector<uint32_t> stk{root};
    while (!stk.empty()) {
      const uint32_t cur = stk.back();
      stk.pop_back();
      if (seen[cur]) continue;
      seen[cur] = 1;
      if (const uint32_t m = program.MaskOf(cur); m != LambScalar::kRootMask)
        stk.push_back(m - 1U);
      program.ForEachOperand(
          cur, [&](uint32_t ch, LambScalar::Mask) { stk.push_back(ch); });
    }
    vector<uint32_t> order;
    for (uint32_t id = 0; id < seen.size(); ++id) {
      if (seen[id]) order.push_back(id);
    }
    return order;
  };
  // For an all-pure AND conjunct, drop enclosing ancestor masks from the cone
  // when every remaining instruction is strictly total (so a kForBp/kFlat
  // conjunct does not pull an earlier kDict/kRle sibling's decode/bounds check
  // into its cone or block SIMD prefix fusion / late scheduling).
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
          ins.type != ValueType::kDouble && [&]() {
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
                return ins.unary != UnaryOperation::kMinus;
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
    vector<uint32_t> order;
    for (uint32_t id = 0; id < seen.size(); ++id) {
      if (seen[id]) order.push_back(id);
    }
    return order;
  };
  // kFlat/kConst/kForBp conjuncts filter rows BEFORE kDict/kRowRef decodes.
  vector<uint32_t> conjuncts;
  const auto root_id = static_cast<uint32_t>(program.code.size() - 1U);
  auto is_and = [&](uint32_t id) {
    return program.code[id].kind == LambScalar::Kind::kBinary &&
           program.code[id].op == BinaryOperation::kAnd;
  };
  if (is_filter && is_and(root_id)) {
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
             program.code[id].type == ValueType::kInt64;
    });
    if (conjuncts.size() < 2U || !all_pure) conjuncts.clear();
    auto lateness = [&](uint32_t root) {
      int rank = 0;
      for (const uint32_t id : conjunct_cone(root)) {
        const auto& ins = program.code[id];
        if (ins.kind != LambScalar::Kind::kInput) continue;
        const EK k = read_specs[ins.lhs].kind;
        rank = std::max(rank, k == EK::kRowRef                  ? 2
                              : k == EK::kDict || k == EK::kRle ? 1
                                                                : 0);
      }
      return rank;
    };
    std::ranges::stable_sort(conjuncts, {}, lateness);
  }

  // The run descriptor and the hoisted columns/literals one function needs.
  struct Column {
    Val* data{nullptr};
    Val* null_bm{nullptr};
    Val* aux_ptr{nullptr};
    Val* aux_null_bm{nullptr};
    Val* param0{nullptr};
    Val* param1{nullptr};
    Val* first_row{nullptr};
  };
  struct Binding {
    LFn* fn{nullptr};
    BB* err_bb{nullptr};
    Val* cols{nullptr};
    Val* sel{nullptr};
    Val* count{nullptr};
    Val* rows{nullptr};
    Val* vals{nullptr};
    Val* nulls{nullptr};
    vector<Column> col;
    vector<Val*> lit;
    vector<uint8_t> needed;  // Columns read by `order`.
    vector<uint32_t> order;  // Instructions to evaluate.
    vector<size_t> rle;      // Needed RLE columns (loop-carried cursors).
  };
  auto load_field = [&](Val* base, Ty* ty, size_t off, unsigned align = 8) {
    return u.Load(ty, u.b.CreateInBoundsGEP(u.i8, base, u.I64(off)), align);
  };
  auto hoist_col = [&](Val* cols, size_t c) {
    const auto& s = read_specs[c];
    Val* cp =
        u.b.CreateInBoundsGEP(u.i8, cols, u.I64(c * sizeof(EncodedColRuntime)));
    Column h;
    if (s.kind == EK::kConst) {
      if (!s.const_is_null) {
        h.param0 = load_field(cp, u.i64, offsetof(EncodedColRuntime, param0));
      }
      return h;
    }
    h.data = load_field(cp, u.ptr, offsetof(EncodedColRuntime, data));
    if (s.has_nulls) {
      h.null_bm = load_field(cp, u.ptr, offsetof(EncodedColRuntime, null_bm));
    }
    if (s.kind == EK::kDict || s.kind == EK::kRle || s.kind == EK::kRowRef) {
      h.aux_ptr = load_field(cp, u.ptr, offsetof(EncodedColRuntime, aux_ptr));
      h.param1 = load_field(cp, u.i64, offsetof(EncodedColRuntime, param1));
    }
    if (s.kind == EK::kRowRef) {
      h.aux_null_bm =
          load_field(cp, u.ptr, offsetof(EncodedColRuntime, aux_null_bm));
    }
    if (s.kind == EK::kForBp) {
      h.param0 = load_field(cp, u.i64, offsetof(EncodedColRuntime, param0));
      h.param1 =
          s.unit_stride
              ? static_cast<Val*>(u.I64(1))
              : load_field(cp, u.i64, offsetof(EncodedColRuntime, param1));
      h.first_row =
          s.zero_first_row
              ? static_cast<Val*>(u.I64(0))
              : u.Z64(load_field(cp, u.i32,
                                 offsetof(EncodedColRuntime, first_row), 4));
    }
    return h;
  };
  const llvm::GlobalValue::LinkageTypes kPrivate = LFn::PrivateLinkage;
  // Creates one function over `EncStageRunDesc*` (plus i64 `extra` arguments)
  // with a cold UINT64_MAX error exit; only external functions are inlinable.
  auto open_fn = [&](const std::string& name,
                     llvm::GlobalValue::LinkageTypes linkage, unsigned extra,
                     vector<uint32_t> order) {
    vector<Ty*> args(1U + extra, u.i64);
    args[0] = u.ptr;
    Binding b;
    b.order = std::move(order);
    b.fn = u.CreateFn(u.i64, args, name, linkage);
    b.fn->addFnAttr(llvm::Attribute::NoUnwind);
    b.fn->addFnAttr(llvm::Attribute::WillReturn);
    if (linkage == kPrivate) b.fn->addFnAttr(llvm::Attribute::NoInline);
    if (tier != jit_detail::JitCompileTier::kTierD) {
      jit_detail::AddNoCaptureParamAttr(b.fn, 0);
      b.fn->addParamAttr(0, llvm::Attribute::ReadOnly);
      b.fn->addParamAttr(0, llvm::Attribute::getWithDereferenceableBytes(
                                *u.ctx, sizeof(EncStageRunDesc)));
    }
    BB* entry = u.Entry(b.fn);
    b.err_bb = u.BB(b.fn, "es.err");
    SetIP(u, b.err_bb);
    Ret(u, u.I64(UINT64_MAX));
    SetIP(u, entry);
    Val* d = b.fn->getArg(0);
    b.cols = load_field(d, u.ptr, offsetof(EncStageRunDesc, cols));
    Val* lits = load_field(d, u.ptr, offsetof(EncStageRunDesc, lit_vals));
    b.sel = load_field(d, u.ptr, offsetof(EncStageRunDesc, sel));
    b.count = load_field(d, u.i64, offsetof(EncStageRunDesc, count));
    b.rows = load_field(d, u.ptr, offsetof(EncStageRunDesc, out_rows));
    b.vals = load_field(d, u.ptr, offsetof(EncStageRunDesc, out_vals));
    b.nulls = load_field(d, u.ptr, offsetof(EncStageRunDesc, out_nulls));
    b.col.resize(read_specs.size());
    b.needed.assign(read_specs.size(), 0);
    b.lit.assign(program.num_frame_slots, nullptr);
    for (const uint32_t id : b.order) {
      const auto& inst = program.code[id];
      if (inst.kind == LambScalar::Kind::kInput && !b.needed[inst.lhs]) {
        b.needed[inst.lhs] = 1;
        if (read_specs[inst.lhs].kind == EK::kRle) b.rle.push_back(inst.lhs);
      } else if (inst.kind == LambScalar::Kind::kFrameSlot &&
                 b.lit[inst.lhs] == nullptr) {
        b.lit[inst.lhs] =
            u.LoadAt(u.i64, lits, u.I64(inst.lhs), alignof(int64_t), true);
      }
    }
    return b;
  };
  // C10: inputs and outputs never overlap, so every memory access is tagged
  // with one of two disjoint alias scopes.
  auto close_fn = [&](const Binding& b) {
    if (tier == jit_detail::JitCompileTier::kTierD) return;
    vector<const Val*> in{b.fn->getArg(0), b.cols, b.sel};
    for (const auto& c : b.col)
      in.insert(in.end(), {c.data, c.null_bm, c.aux_ptr, c.aux_null_bm});
    TagDisjointMemOps(b.fn, "tinylamb.encoded",
                      {{"in", in}, {"out", {b.rows, b.vals, b.nulls}}});
  };

  // `v` if `cond` holds, else `dflt`, without executing `emit` otherwise.
  auto guarded = [&](Val* cond, const char* tag, Val* dflt, auto&& emit) {
    if (cond == BTrue(u)) return emit();
    return u.IfElse(cond, tag, emit, [&]() -> Val* { return dflt; });
  };
  auto bit_at = [&](Val* bm, Val* idx) -> Val* {
    if (bm == nullptr) return BFalse(u);
    return guarded(u.b.CreateIsNotNull(bm), "es.bm", BFalse(u), [&]() -> Val* {
      return IsNull(bm, idx, nullptr, nullptr, /*inbounds=*/true);
    });
  };
  // First run whose end is beyond row `pr`.
  auto rle_search = [&](const Column& h, Val* pr) -> Val* {
    LFn* f = u.b.GetInsertBlock()->getParent();
    BB* pre = u.b.GetInsertBlock();
    BB* hdr = u.BB(f, "es.rbh");
    BB* step = u.BB(f, "es.rbb");
    BB* done = u.BB(f, "es.rbd");
    Br(u, hdr);
    SetIP(u, hdr);
    auto* lo = u.b.CreatePHI(u.i64, 2, "es.lo");
    auto* hi = u.b.CreatePHI(u.i64, 2, "es.hi");
    lo->addIncoming(u.I64(0), pre);
    hi->addIncoming(h.param1, pre);
    CBr(u, u.Ult(lo, hi), step, done);
    SetIP(u, step);
    Val* mid = u.Add(lo, u.LShr(u.Sub(hi, lo), u.I64(1)));
    Val* end = u.Z64(u.LoadAt(u.i32, h.aux_ptr, mid, 4, true));
    Val* right = u.Ule(end, pr);
    lo->addIncoming(u.Sel(right, u.Add(mid, u.I64(1)), lo), step);
    hi->addIncoming(u.Sel(right, hi, mid), step);
    Br(u, hdr);
    SetIP(u, done);
    return lo;
  };
  // Advances a run cursor to the run containing `pr` (rows ascend).
  auto rle_advance = [&](const Column& h, Val* cur, Val* pr) -> Val* {
    LFn* f = u.b.GetInsertBlock()->getParent();
    BB* pre = u.b.GetInsertBlock();
    BB* hdr = u.BB(f, "es.rah");
    BB* cmp = u.BB(f, "es.rcmp");
    BB* step = u.BB(f, "es.ras");
    BB* done = u.BB(f, "es.rad");
    Br(u, hdr);
    SetIP(u, hdr);
    auto* r = u.b.CreatePHI(u.i64, 2, "es.r");
    r->addIncoming(cur, pre);
    CBr(u, u.Ult(r, h.param1), cmp, done);
    SetIP(u, cmp);
    Val* end = u.Z64(u.LoadAt(u.i32, h.aux_ptr, r, 4, true));
    CBr(u, u.Ule(end, pr), step, done);
    SetIP(u, step);
    r->addIncoming(u.b.CreateAdd(r, u.I64(1), "", true), step);
    Br(u, hdr);
    SetIP(u, done);
    return r;
  };

  // Reads column `c` at row `pr` of the function `b` as one scalar lane. Rows
  // of a selection may be kNullRowIndex. `run` is the RLE run holding `pr`.
  auto read_scalar = [&](const Binding& b, const Column& h, size_t c, Val* pr,
                         bool nullable_row, Val* run) -> SsaLane {
    const auto& s = read_specs[c];
    if (s.kind == EK::kConst) {
      if (s.const_is_null) return {u.I64(0), BTrue(u)};
      return {h.param0, BFalse(u)};
    }
    auto fail_if = [&](Val* bad) {
      BB* ok = u.BB(b.fn, "es.ok");
      CBr(u, bad, b.err_bb, ok, u.UnlikelyWeights());
      SetIP(u, ok);
    };
    // Emits `read` for non-NULL rows only; NULL rows yield {0, NULL}.
    auto present = [&](Val* absent, const char* tag, auto&& read) -> SsaLane {
      if (absent == BFalse(u)) return read();
      BB* pre = u.b.GetInsertBlock();
      BB* go = u.BB(b.fn, tag);
      BB* join = u.BB(b.fn, std::string(tag) + ".j");
      CBr(u, absent, join, go);
      SetIP(u, go);
      const SsaLane x = read();
      BB* end = u.b.GetInsertBlock();
      Br(u, join);
      SetIP(u, join);
      return {u.Phi2(u.i64, u.I64(0), pre, x.bits, end),
              u.Phi2(u.i1, BTrue(u), pre, x.is_null, end)};
    };
    auto cell = [&](Val* data, Val* bm, Val* idx) -> SsaLane {
      return present(bit_at(bm, idx), "es.cell", [&]() -> SsaLane {
        return {u.LoadAt(u.i64, data, idx, alignof(uint64_t), true), BFalse(u)};
      });
    };
    Val* no_row = nullable_row ? u.Eq(pr, u.I64(uint64_t{kNullRowIndex}))
                               : static_cast<Val*>(BFalse(u));
    return present(no_row, "es.row", [&]() -> SsaLane {
      if (s.kind == EK::kRle) {
        if (run == nullptr) run = rle_search(h, pr);
        fail_if(u.b.CreateICmpUGE(run, h.param1));
        return cell(h.data, h.null_bm, run);
      }
      if (s.kind == EK::kFlat) return cell(h.data, h.null_bm, pr);
      return present(bit_at(h.null_bm, pr), "es.dec", [&]() -> SsaLane {
        if (s.kind == EK::kDict) {
          Val* code = u.Z64(EmitByteAlignedCodes(
              u, h.data, pr, static_cast<uint8_t>(s.width_spec * 8U), 1U,
              /*swap=*/false));
          fail_if(u.b.CreateICmpUGE(code, h.param1));
          return {u.LoadAt(u.i64, h.aux_ptr, code, alignof(uint64_t), true),
                  BFalse(u)};
        }
        if (s.kind == EK::kRowRef) {
          Val* ref = u.Z64(EmitByteAlignedCodes(
              u, h.data, pr, static_cast<uint8_t>(s.width_spec * 8U), 1U,
              /*swap=*/false));
          Val* bad = u.Or(u.Eq(ref, u.I64(uint64_t{kNullRowIndex})),
                          u.b.CreateICmpUGE(ref, h.param1));
          return present(bad, "es.ref", [&]() -> SsaLane {
            return cell(h.aux_ptr, h.aux_null_bm, ref);
          });
        }
        return {EmitForBpLanes(u, s, h.data, h.param0, h.param1,
                               u.Add(h.first_row, pr), 1U, u.i64),
                BFalse(u)};
      });
    });
  };

  // L7/register pressure: heavy codecs of a multi-codec stage decode in their
  // own noinline helper `{value, status}` (0 ok, 1 NULL, 2 error).
  vector<LFn*> dec_helpers(read_specs.size(), nullptr);
  auto* dec_ret_ty = llvm::StructType::get(*u.ctx, {u.i64, u.i64});
  auto is_heavy = [&](size_t c) {
    return read_specs[c].kind != EK::kFlat && read_specs[c].kind != EK::kConst;
  };
  auto make_decode_helper = [&](size_t c) {
    Binding b;
    b.fn = u.CreateFn(dec_ret_ty, {u.ptr, u.i64},
                      "tinylamb_enc_dec_" + std::to_string(c), kPrivate);
    b.fn->addFnAttr(llvm::Attribute::NoUnwind);
    b.fn->addFnAttr(llvm::Attribute::WillReturn);
    b.fn->addFnAttr(llvm::Attribute::NoInline);
#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
    if (tier != jit_detail::JitCompileTier::kTierD) {
      b.fn->setCallingConv(llvm::CallingConv::PreserveMost);
    }
#endif
    if (tier != jit_detail::JitCompileTier::kTierD) {
      jit_detail::AddNoCaptureParamAttr(b.fn, 0);
      b.fn->addParamAttr(0, llvm::Attribute::ReadOnly);
      b.fn->addParamAttr(0, llvm::Attribute::NonNull);
    }
    BB* entry = u.Entry(b.fn);
    b.err_bb = u.BB(b.fn, "ed.err");
    SetIP(u, b.err_bb);
    Ret(u, llvm::ConstantStruct::get(dec_ret_ty, {u.I64(0), u.I64(2)}));
    SetIP(u, entry);
    const SsaLane x =
        read_scalar(b, hoist_col(b.fn->getArg(0), c), c, b.fn->getArg(1),
                    /*nullable_row=*/true, nullptr);
    Val* r =
        u.b.CreateInsertValue(llvm::PoisonValue::get(dec_ret_ty), x.bits, 0);
    Ret(u, u.b.CreateInsertValue(r, u.Z64(x.is_null), 1));
    return b.fn;
  };

  const string_view feats =
      jit_detail::SharedOrcJitEngine::Global().TargetFeatures();
  auto no_lanes = [&](unsigned w) -> Val* {
    return llvm::ConstantInt::getFalse(
        w > 1U ? static_cast<Ty*>(llvm::FixedVectorType::get(u.i1, w)) : u.i1);
  };
  auto passes = [&](const SsaLane& x) {
    return u.And(u.Not(x.is_null), u.Ne(x.bits, LaneC(x.bits, 0)));
  };
  // Reads the needed columns and evaluates `b.order` for the lane group at
  // physical row `pr`, leaving through `err_bb` when any lane fails.
  struct Group {
    vector<SsaLane> in;
    vector<SsaLane> val;
    Val* err{nullptr};
  };
  auto read_col = [&](const Binding& b, const LaneShape& sh, size_t c, Val* pr,
                      bool nullable_row, Val* run) -> SsaLane {
    if (!b.needed[c]) return {};
    if (sh.width == 1U) {
      if (dec_helpers[c] == nullptr || run != nullptr) {
        return read_scalar(b, b.col[c], c, pr, nullable_row, run);
      }
      auto* pair_call = u.b.CreateCall(dec_helpers[c], {b.cols, pr});
      pair_call->setCallingConv(dec_helpers[c]->getCallingConv());
      Val* pair = pair_call;
      Val* status = u.b.CreateExtractValue(pair, 1);
      if (read_specs[c].kind == EK::kDict || read_specs[c].kind == EK::kRle) {
        BB* ok = u.BB(b.fn, "es.dok");
        CBr(u, u.Eq(status, u.I64(2)), b.err_bb, ok, u.UnlikelyWeights());
        SetIP(u, ok);
      }
      return {u.b.CreateExtractValue(pair, 0), u.Ne(status, u.I64(0))};
    }
    const auto& s = read_specs[c];
    const Column& h = b.col[c];
    if (s.kind == EK::kConst) {
      Val* v = s.const_is_null ? u.I64(0) : h.param0;
      return {u.b.CreateVectorSplat(sh.width, u.b.CreateTrunc(v, sh.elem)),
              s.const_is_null ? u.Not(no_lanes(sh.width)) : no_lanes(sh.width)};
    }
    if (s.kind == EK::kFlat) {
      auto* v =
          u.Load(llvm::FixedVectorType::get(u.i64, sh.width),
                 u.b.CreateInBoundsGEP(u.i64, h.data, pr), alignof(int64_t));
      return {u.b.CreateTrunc(v, LaneTy(v, sh.elem)), no_lanes(sh.width)};
    }
    return {EmitForBpLanes(u, s, h.data, h.param0, h.param1,
                           u.Add(h.first_row, pr), sh.width, sh.elem),
            no_lanes(sh.width)};
  };
  auto eval_group = [&](const Binding& b, const LaneShape& sh, Group& g) {
    g.err = EmitFrameLanes(
        u, program, opt, b.order, sh, [&](uint32_t slot) { return g.in[slot]; },
        [&](uint32_t slot) { return b.lit[slot]; }, g.val);
  };
  auto error_barrier = [&](const Binding& b, const Group& g) {
    if (g.err == LaneB(g.err, false)) return;
    BB* ok = u.BB(b.fn, "es.ok");
    CBr(u, g.err->getType()->isVectorTy() ? u.b.CreateOrReduce(g.err) : g.err,
        b.err_bb, ok, u.UnlikelyWeights());
    SetIP(u, ok);
  };

  // Emits the whole region over [begin, end) and returns the output cursor.
  // `in_place` re-filters the rows already published at out_rows[begin..end).
  auto emit_rows =
      [&](const Binding& b, const LaneShape& sh, Val* begin, Val* end,
          Val* cursor, Val* null_word, bool with_sel, bool in_place,
          uint32_t root, const std::string& tag,
          span<const uint32_t> extra_roots = {}) -> std::pair<Val*, Val*> {
    const unsigned w = sh.width;
    vector<Val*> inits{is_filter ? cursor : null_word};
    const bool carry_rle = w == 1U && !with_sel && !b.rle.empty();
    if (carry_rle) {
      // Tiles start mid-column: position each run cursor once per call.
      Val* first = begin;
      if (in_place) {
        first = guarded(u.Ult(begin, end), "es.r0", u.I64(0), [&]() -> Val* {
          return u.Z64(u.LoadAt(u.i32, b.rows, begin, 4, true));
        });
      }
      for (const size_t c : b.rle) {
        inits.push_back(first == u.I64(0) ? first
                                          : rle_search(b.col[c], first));
      }
    }
    Group g;
    auto res = EmitRegion(
        w, b.fn, sp, 0, static_cast<uint32_t>(sp.ops.size()), begin, end, inits,
        tag,
        RegionHooks{
            .begin = [&](RegionValueEnv& env) {
              g.in.assign(read_specs.size(), {});
              env.row = in_place
                            ? u.Z64(u.LoadAt(u.i32, b.rows, env.lane, 4, true))
                            : env.lane;
              env.key = with_sel
                            ? u.Z64(u.LoadAt(u.i32, b.sel, env.row, 4, true))
                            : env.row;
            },
            .read = [&](const StageProgram::Op& op, RegionValueEnv& env) {
              const size_t c = op.scalar_id;
              // A decoded column binds at its decode op, not at its scan.
              if (op.kind == StageProgram::OpKind::kScanCol &&
                  read_specs[c].kind != EK::kFlat) {
                return;
              }
              Val* run = nullptr;
              if (carry_rle && b.needed[c] && read_specs[c].kind == EK::kRle) {
                const size_t k =
                    1U + static_cast<size_t>(std::ranges::find(b.rle, c) -
                                             b.rle.begin());
                run = env.state[k] =
                    rle_advance(b.col[c], env.state[k], env.key);
              }
              g.in[c] = read_col(b, sh, c, env.key, with_sel, run);
            },
            .filter = [&](const StageProgram::Op&, RegionValueEnv&) {
              eval_group(b, sh, g);
            },
            .project = [&](const StageProgram::Op&, RegionValueEnv&) {
              eval_group(b, sh, g);
            },
            .out_store = [&](const StageProgram::Op&, RegionValueEnv& env) {
              Val* row = env.row;
              const SsaLane& x = g.val[root];
              if (is_filter) {
                Val* keep = passes(x);
                for (const uint32_t er : extra_roots) {
                  keep = u.And(keep, passes(g.val[er]));
                }
                env.state[0] = EmitAppendRows(u, b.fn, keep, row, b.rows,
                                              env.state[0], w, feats);
                return;
              }
              Val* v = u.Sel(x.is_null, LaneC(x.bits, 0), LaneBits(u, x.bits));
              if (w > 1U) {
                Ty* wide = LaneTy(v, u.i64);
                v = sh.is_unsigned ? u.b.CreateZExt(v, wide)
                                   : u.b.CreateSExt(v, wide);
              }
              auto* store =
                  u.b.CreateStore(v, u.b.CreateInBoundsGEP(u.i64, b.vals, row));
              store->setAlignment(llvm::Align(alignof(uint64_t)));
              // `Run` pre-zeroes out_nulls, so non-NULL lanes store none.
              if (x.is_null == LaneB(x.is_null, false)) return;
              Val* bits = w > 1U
                              ? u.b.CreateBitCast(x.is_null, u.b.getIntNTy(w))
                              : x.is_null;
              Val* off = u.And(row, u.I64(63));
              Val* word = u.Or(env.state[0], u.Shl(u.Z64(bits), off));
              BB* pre = u.b.GetInsertBlock();
              BB* flush = u.BB(b.fn, "es.nfl");
              BB* next = u.BB(b.fn, "es.nfd");
              CBr(u, u.Eq(off, u.I64(64U - w)), flush, next);
              SetIP(u, flush);
              u.StoreAt(u.i64, word, b.nulls, u.LShr(row, u.I64(6)), 8, true);
              Br(u, next);
              SetIP(u, next);
              env.state[0] = u.Phi2(u.i64, word, pre, u.I64(0), flush);
            },
            .barrier = [&](const StageProgram::Op&, RegionValueEnv&) {
              error_barrier(b, g);
            },
        });
    return is_filter ? std::pair<Val*, Val*>{res[0], null_word}
                     : std::pair<Val*, Val*>{cursor, res[0]};
  };
  auto finish_rows = [&](const Binding& b, std::pair<Val*, Val*> out) {
    if (is_filter) {
      Ret(u, out.first);
      return;
    }
    BB* tail = u.BB(b.fn, "es.tfl");
    BB* done = u.BB(b.fn, "es.td");
    CBr(u, u.Ne(u.And(b.count, u.I64(63)), u.I64(0)), tail, done);
    SetIP(u, tail);
    u.StoreAt(u.i64, out.second, b.nulls, u.LShr(b.count, u.I64(6)), 8, true);
    Br(u, done);
    SetIP(u, done);
    Ret(u, b.count);
  };
  // Sets the pre-zeroed null bits of rows [begin, end) when `is_null`.
  auto emit_null_run = [&](const Binding& b, Val* begin, Val* end,
                           Val* is_null) {
    if (is_null == BFalse(u)) return;
    Val* first = u.LShr(begin, u.I64(6));
    Val* last = u.LShr(u.Add(end, u.I64(63)), u.I64(6));
    EmitLoopRegion<1U>(
        b.fn, first, u.Sel(is_null, last, first), {}, "es.nr",
        [&](Val* w, const auto&) -> vector<Val*> {
          Val* base = u.Shl(w, u.I64(6));
          Val* lo = u.Sel(u.Ult(begin, base), u.I64(0), u.Sub(begin, base));
          Val* room = u.Sub(end, base);
          Val* hi = u.Sel(u.Ult(room, u.I64(64)), room, u.I64(64));
          Val* mask = u.Shl(
              u.LShr(u.I64(~uint64_t{0}), u.Sub(u.I64(64), u.Sub(hi, lo))), lo);
          Val* p = u.b.CreateInBoundsGEP(u.i64, b.nulls, w);
          u.Store(u.Or(u.Load(u.i64, p, 8), mask), p);
          return {};
        });
  };
  auto hoist_needed = [&](Binding& b, bool all) {
    for (size_t c = 0; c < read_specs.size(); ++c) {
      // A contiguous scan walks its RLE runs in line even when a selection
      // decodes them through a helper.
      if (b.needed[c] && (all || dec_helpers[c] == nullptr ||
                          read_specs[c].kind == EK::kRle)) {
        b.col[c] = hoist_col(b.cols, c);
      }
    }
  };
  const LaneShape scalar_shape{.elem = u.i64};
  vector<uint32_t> full_order(program.code.size());
  std::iota(full_order.begin(), full_order.end(), uint32_t{0});

  // C4: `<W x i64>` lanes when every column in `order` reads contiguously and
  // every op has a trap-free vector form; narrower lanes when ranges allow it.
  const auto host_feats = jit_detail::TryGetHostTargetFeaturesLE();
  const unsigned w64 =
      host_feats ? jit_detail::SimdLaneWidth64(
                       *host_feats, jit_detail::PreferJitVectorWidth())
                 : 1U;
  auto is_order_simd_ok = [&](span<const uint32_t> order) -> bool {
    if (single_rle || w64 < 2U) return false;
    for (const uint32_t id : order) {
      const auto& ins = program.code[id];
      if (ins.type == ValueType::kDouble) return false;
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
                         int64_t* hi_out) -> LaneShape {
    LaneShape narrow{.checked = false};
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
      if (ins.kind == LambScalar::Kind::kBinary) {
        fits &= ins.op != BO::kMultiply;
        add_sub += ins.op == BO::kAdd || ins.op == BO::kSubtract;
      }
      if (ins.kind != LambScalar::Kind::kInput) continue;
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
        fits &= f != nullptr && f->range_strength != FactStrength::kNone &&
                f->narrow_signed_bits != 0U;
        need = f != nullptr ? f->narrow_signed_bits : 64U;
      }
      col_bits = std::max(col_bits, need);
    }
    if (any_fl) col_bits = std::max(col_bits, 16U);
    const auto scale = static_cast<int64_t>(add_sub + 1U);
    auto try_lane = [&](unsigned bits, int64_t lo, int64_t hi) {
      if (narrow.elem != nullptr || !fits || col_bits > bits || add_sub > 3U)
        return;
      for (const uint32_t id : order) {
        const auto& ins = program.code[id];
        if (ins.kind != LambScalar::Kind::kImm) continue;
        const int64_t v = program.imm_words[ins.lhs];
        if (v < lo / scale || v > hi / scale) return;
      }
      unsigned w = jit_detail::SimdLaneWidthForBits(
          *host_feats, static_cast<uint8_t>(bits),
          jit_detail::PreferJitVectorWidth());
      if (any_fl) w = std::min(w, 32U);
      if (w <= w64 || w > 64U) return;
      narrow.width = w;
      narrow.elem = u.b.getIntNTy(bits);
      narrow.is_unsigned = lo == 0;
      *lo_out = lo / scale;
      *hi_out = hi / scale;
    };
    // For FastLanes filters, prefer native 32-bit lanes (`<8 x i32>` AVX2 /
    // `<16 x i32>` AVX-512) matching the transposed decode & compress-store.
    if (is_filter && any_fl) try_lane(32U, INT32_MIN, INT32_MAX);
    if (add_sub == 0U && !any_flat) try_lane(8U, 0, UINT8_MAX);
    if (add_sub == 0U) try_lane(8U, INT8_MIN, INT8_MAX);
    try_lane(16U, INT16_MIN, INT16_MAX);
    try_lane(32U, INT32_MIN, INT32_MAX);
    return narrow;
  };
  auto emit_simd_range =
      [&](const Binding& b, Val* begin, Val* end, Val* cursor, uint32_t root,
          const LaneShape& narrow, int64_t lane_lo, int64_t lane_hi,
          LFn* narrow_fn, const std::string& pfx,
          span<const uint32_t> extra_roots = {})
      -> std::pair<Val*, std::pair<Val*, Val*>> {
    Val* start = begin;
    std::pair<Val*, Val*> at{cursor, u.I64(0)};
    BB* narrow_bb = nullptr;
    BB* join_bb = nullptr;
    Val* narrow_end = nullptr;
    Val* narrow_out = nullptr;
    if (narrow.elem != nullptr) {
      Val* ok = BTrue(u);
      auto require = [&](Val* v) {
        ok = u.And(ok, u.Not(EmitOutside(u, v, lane_lo, lane_hi)));
      };
      for (size_t c = 0; c < read_specs.size(); ++c) {
        const auto& s = read_specs[c];
        const Column& h = b.col[c];
        if (!b.needed[c]) continue;
        if (s.kind == EK::kConst && !s.const_is_null) require(h.param0);
        if (s.kind != EK::kForBp) continue;
        if (s.fastlanes) {
          ok = u.And(ok, u.Eq(u.And(u.Add(h.first_row, begin),
                                    u.I64(narrow.width - 1U)),
                              u.I64(0)));
        }
        const uint64_t max_code =
            s.width_spec == 0U ? 0U : (uint64_t{1} << s.width_spec) - 1U;
        auto [reach, ovf] =
            EmitOvf(u, Intr::umul_with_overflow, u.I64(max_code), h.param1);
        auto [top, top_ovf] =
            EmitOvf(u, Intr::sadd_with_overflow, h.param0, reach);
        ok = u.And(ok, u.And(u.Not(u.Or(ovf, top_ovf)),
                             u.Ule(reach, u.I64(INT64_MAX))));
        require(h.param0);
        require(top);
      }
      for (Val* lit : b.lit) {
        if (lit != nullptr) require(lit);
      }
      const uint64_t step = is_filter ? narrow.width : 64U;
      Val* span_n = u.And(u.Sub(end, begin), u.I64(~(step - 1U)));
      narrow_end = u.Add(begin, span_n);
      ok = u.And(ok, u.Ne(span_n, u.I64(0)));
      narrow_bb = u.BB(b.fn, pfx + ".nar");
      join_bb = u.BB(b.fn, pfx + ".aft");
      BB* wide_bb = u.BB(b.fn, pfx + ".wide");
      CBr(u, ok, narrow_bb, wide_bb);
      SetIP(u, narrow_bb);
      if (narrow_fn != nullptr) {
        narrow_out = u.b.CreateCall(narrow_fn, {b.fn->getArg(0), narrow_end});
      } else {
        const auto no =
            emit_rows(b, narrow, begin, narrow_end, cursor, u.I64(0), false,
                      false, root, pfx + ".nv", extra_roots);
        narrow_out = is_filter ? no.first : narrow_end;
      }
      narrow_bb = u.b.GetInsertBlock();
      Br(u, join_bb);
      SetIP(u, wide_bb);
    }
    Val* aligned = BTrue(u);
    for (size_t c = 0; c < read_specs.size(); ++c) {
      const auto& s = read_specs[c];
      if (b.needed[c] && s.kind == EK::kForBp && s.fastlanes &&
          s.width_spec > 0U && s.width_spec != 32U && s.width_spec != 64U) {
        aligned =
            u.And(aligned,
                  u.Eq(u.And(u.Add(b.col[c].first_row, begin), u.I64(w64 - 1U)),
                       u.I64(0)));
      }
    }
    Val* wide_len = u.And(u.Sub(end, begin), u.I64(~uint64_t{w64 - 1U}));
    start = u.Sel(aligned, u.Add(begin, wide_len), begin);
    at = emit_rows(b, {.width = w64, .elem = u.i64}, begin, start, cursor,
                   u.I64(0), false, false, root, pfx + ".v", extra_roots);
    if (narrow.elem != nullptr) {
      BB* wide_end = u.b.GetInsertBlock();
      Br(u, join_bb);
      SetIP(u, join_bb);
      start = u.Phi2(u.i64, narrow_end, narrow_bb, start, wide_end);
      at = {u.Phi2(u.i64, narrow_out, narrow_bb, at.first, wide_end),
            u.Phi2(u.i64, u.I64(0), narrow_bb, at.second, wide_end)};
    }
    return {start, at};
  };

  // Fuse compact all-SIMD multi-conjunct filters (e.g. FastLanes/Flat numeric
  // predicates over <= 4 columns) into one Path C SIMD pass instead of
  // materializing `out_rows` between separate scalar conjunct functions.
  const bool simd_ok = is_order_simd_ok(full_order);
  if (!all_const && conjuncts.size() >= 2U && simd_ok &&
      program.num_frame_slots <= 8U && program.code.size() <= 40U) {
    vector<uint8_t> seen_col(read_specs.size(), 0);
    size_t distinct_cols = 0;
    for (const auto& ins : program.code) {
      if (ins.kind == LambScalar::Kind::kInput && !seen_col[ins.lhs]) {
        seen_col[ins.lhs] = 1;
        ++distinct_cols;
      }
    }
    if (distinct_cols <= 4U) conjuncts.clear();
  }

  // Path S1/S2 + L19 vertical slicing + L5a: every pure conjunct of a filter
  // is its own noinline function hoisting only its 1-2 columns. The driver
  // runs them tile by tile, each compacting the tile's survivors in place, so
  // both the decoded columns and `out_rows` stay in L1/L2 across conjuncts.
  if (!all_const && conjuncts.size() >= 2U) {
    vector<vector<uint32_t>> conj_cones;
    conj_cones.reserve(conjuncts.size());
    for (const uint32_t r : conjuncts) conj_cones.push_back(conjunct_cone(r));
    // Fuse the leading SIMD-eligible prefix (<= 4 columns, <= 40 insts) into a
    // single dense vectorized pass so shared columns unpack once before any
    // trailing kDict/kRle/kRowRef conjunct runs on the surviving rows.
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
          if (ins.kind == LambScalar::Kind::kInput && !seen_col[ins.lhs]) {
            ++add_col;
          }
        }
        if (merged_cnt + add_inst > 40U || distinct_cols + add_col > 4U) break;
        for (const uint32_t id : conj_cones[ci]) {
          if (merged[id]) continue;
          merged[id] = 1;
          ++merged_cnt;
          const auto& ins = program.code[id];
          if (ins.kind == LambScalar::Kind::kInput && !seen_col[ins.lhs]) {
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
    vector<LFn*> conj_fns;
    for (size_t ci = 0; ci < conjuncts.size();) {
      const bool is_fused = ci == 0U && simd_prefix >= 2U;
      const size_t step = is_fused ? simd_prefix : 1U;
      const span<const uint32_t> extra =
          is_fused ? span<const uint32_t>(conjuncts.data() + 1U, step - 1U)
                   : span<const uint32_t>{};
      Binding b = open_fn(
          "tinylamb_enc_conj_" + std::to_string(conj_fns.size()), kPrivate, 3U,
          is_fused ? std::move(prefix_order) : conj_cones[ci]);
      hoist_needed(b, /*all=*/true);
      Val* begin = b.fn->getArg(1);
      Val* end = b.fn->getArg(2);
      Val* out = b.fn->getArg(3);
      BB* dense = u.BB(b.fn, "ec.d");
      BB* sel = u.BB(b.fn, "ec.s");
      CBr(u, u.b.CreateIsNotNull(b.sel), sel, dense);
      SetIP(u, dense);
      if (ci == 0U && is_order_simd_ok(b.order)) {
        int64_t clo = 0;
        int64_t chi = 0;
        const LaneShape cnarrow = pick_narrow(b.order, &clo, &chi);
        const auto [tail, at] =
            emit_simd_range(b, begin, end, out, conjuncts[0], cnarrow, clo, chi,
                            nullptr, "ec", extra);
        Ret(u, emit_rows(b, scalar_shape, tail, end, at.first, u.I64(0), false,
                         false, conjuncts[0], "ec.dl", extra)
                   .first);
      } else {
        Ret(u, emit_rows(b, scalar_shape, begin, end, out, u.I64(0), false,
                         /*in_place=*/!conj_fns.empty(), conjuncts[ci], "ec.dl",
                         extra)
                   .first);
      }
      SetIP(u, sel);
      Ret(u, emit_rows(b, scalar_shape, begin, end, out, u.I64(0), true,
                       /*in_place=*/!conj_fns.empty(), conjuncts[ci], "ec.sl",
                       extra)
                 .first);
      close_fn(b);
      conj_fns.push_back(b.fn);
      ci += step;
    }
    Binding b = open_fn(string(fn_name), LFn::ExternalLinkage, 0U, {});
    auto res = EmitTiledLoopRegion(
        b.fn, u.I64(0), b.count, tile_rows, {u.I64(0)}, "es.tile",
        [&](Val* tile_start, Val* tile_end, Val*,
            const auto& st) -> vector<Val*> {
          BB* done = u.BB(b.fn, "es.tile.next");
          auto* out = llvm::PHINode::Create(
              u.i64, static_cast<unsigned>(conj_fns.size()), "es.o", done);
          Val* begin = tile_start;
          Val* end = tile_end;
          for (size_t ci = 0; ci < conj_fns.size(); ++ci) {
            end = u.b.CreateCall(conj_fns[ci],
                                 {b.fn->getArg(0), begin, end, st[0]});
            begin = st[0];
            BB* ok = u.BB(b.fn, "es.ok");
            CBr(u, u.Eq(end, u.I64(UINT64_MAX)), b.err_bb, ok,
                u.UnlikelyWeights());
            SetIP(u, ok);
            out->addIncoming(end, ok);
            if (ci + 1U == conj_fns.size()) {
              Br(u, done);
              break;
            }
            BB* more = u.BB(b.fn, "es.c" + std::to_string(ci));
            CBr(u, u.Eq(end, begin), done, more);
            SetIP(u, more);
          }
          SetIP(u, done);
          return {out};
        });
    Ret(u, res[0]);
    return true;
  }

  // Path A: an all-kConst stage is evaluated once in the prologue
  // (FreqScope::kUniform) and broadcast.
  if (all_const) {
    Binding b = open_fn(string(fn_name), LFn::ExternalLinkage, 0U, full_order);
    hoist_needed(b, /*all=*/true);
    BB* empty = u.BB(b.fn, "es.cz");
    BB* some = u.BB(b.fn, "es.cnz");
    CBr(u, u.Eq(b.count, u.I64(0)), empty, some);
    SetIP(u, empty);
    Ret(u, u.I64(0));
    SetIP(u, some);
    Group g;
    for (size_t c = 0; c < read_specs.size(); ++c)
      g.in.push_back(read_col(b, scalar_shape, c, u.I64(0), false, nullptr));
    eval_group(b, scalar_shape, g);
    error_barrier(b, g);
    const SsaLane& x = g.val.back();
    if (is_filter) {
      BB* fill = u.BB(b.fn, "es.cf");
      CBr(u, passes(x), fill, empty);
      SetIP(u, fill);
      EmitLoopRegion<1U>(b.fn, u.I64(0), b.count, {}, "es.cfl",
                         [&](Val* i, const auto&) -> vector<Val*> {
                           u.StoreAt(u.i32, u.b.CreateTrunc(i, u.i32), b.rows,
                                     i, 4, true);
                           return {};
                         });
    } else {
      Val* v = u.Sel(x.is_null, u.I64(0), LaneBits(u, x.bits));
      EmitLoopRegion<1U>(b.fn, u.I64(0), b.count, {}, "es.cp",
                         [&](Val* i, const auto&) -> vector<Val*> {
                           u.StoreAt(u.i64, v, b.vals, i, 8, true);
                           return {};
                         });
      emit_null_run(b, u.I64(0), b.count, x.is_null);
    }
    Ret(u, b.count);
    close_fn(b);
    return true;
  }

  // Everything else runs a selection through one scalar helper function and
  // contiguous rows through the paths below.
  if (!single_rle) {
    size_t heavy = 0;
    for (size_t c = 0; c < read_specs.size(); ++c) heavy += is_heavy(c);
    for (size_t c = 0; c < read_specs.size() && heavy >= 2U; ++c) {
      if (is_heavy(c)) dec_helpers[c] = make_decode_helper(c);
    }
  }
  Binding sel_fn = open_fn("tinylamb_enc_sel", kPrivate, 0U, full_order);
  hoist_needed(sel_fn, /*all=*/false);
  finish_rows(sel_fn, emit_rows(sel_fn, scalar_shape, u.I64(0), sel_fn.count,
                                u.I64(0), u.I64(0), /*with_sel=*/true,
                                /*in_place=*/false, root_id, "es.sl"));
  close_fn(sel_fn);

  int64_t lane_lo = 0;
  int64_t lane_hi = 0;
  const LaneShape narrow =
      simd_ok ? pick_narrow(full_order, &lane_lo, &lane_hi) : LaneShape{};
  LFn* narrow_fn = nullptr;
  if (narrow.elem != nullptr) {
    Binding nb = open_fn("tinylamb_enc_narrow", kPrivate, 1U, full_order);
    hoist_needed(nb, /*all=*/true);
    Val* end = nb.fn->getArg(1);
    const auto out = emit_rows(nb, narrow, u.I64(0), end, u.I64(0), u.I64(0),
                               false, false, root_id, "es.nv");
    Ret(u, is_filter ? out.first : end);
    close_fn(nb);
    narrow_fn = nb.fn;
  }

  Binding b = open_fn(string(fn_name), LFn::ExternalLinkage, 0U, full_order);
  hoist_needed(b, /*all=*/simd_ok);
  BB* dense_bb = u.BB(b.fn, "es.dense");
  BB* sel_bb = u.BB(b.fn, "es.sel");
  CBr(u, u.b.CreateIsNotNull(b.sel), sel_bb, dense_bb);
  SetIP(u, sel_bb);
  Ret(u, u.b.CreateCall(sel_fn.fn, {b.fn->getArg(0)}));
  SetIP(u, dense_bb);

  // Path B: a single RLE column is evaluated once per run (FreqScope::kRun).
  if (single_rle) {
    auto res = EmitLoopRegion<1U>(
        b.fn, u.I64(0), b.col[0].param1, {u.I64(0), u.I64(0)}, "es.rle",
        [&](Val* run, const auto& st) -> vector<Val*> {
          Val* begin = st[0];
          Val* raw_end = u.Z64(u.LoadAt(u.i32, b.col[0].aux_ptr, run, 4, true));
          Val* end = u.Sel(u.Ult(raw_end, b.count), raw_end, b.count);
          BB* pre = u.b.GetInsertBlock();
          BB* go = u.BB(b.fn, "es.rrun");
          BB* next = u.BB(b.fn, "es.rskp");
          CBr(u, u.Ult(begin, end), go, next);
          SetIP(u, go);
          Group g;
          g.in = {read_col(b, scalar_shape, 0, begin, false, run)};
          eval_group(b, scalar_shape, g);
          error_barrier(b, g);
          const SsaLane& x = g.val.back();
          Val* n = u.Sub(end, begin);
          if (is_filter) {
            // A rejected run publishes no row.
            n = u.Sel(passes(x), n, u.I64(0));
            EmitLoopRegion<1U>(
                b.fn, u.I64(0), n, {}, "es.rfill",
                [&](Val* k, const auto&) -> vector<Val*> {
                  u.StoreAt(u.i32, u.b.CreateTrunc(u.Add(begin, k), u.i32),
                            b.rows, u.Add(st[1], k), 4, true);
                  return {};
                });
          } else {
            Val* v = u.Sel(x.is_null, u.I64(0), LaneBits(u, x.bits));
            EmitLoopRegion<1U>(b.fn, begin, end, {}, "es.rpf",
                               [&](Val* i, const auto&) -> vector<Val*> {
                                 u.StoreAt(u.i64, v, b.vals, i, 8, true);
                                 return {};
                               });
            emit_null_run(b, begin, end, x.is_null);
          }
          Val* out = u.Add(st[1], n);
          BB* go_end = u.b.GetInsertBlock();
          Br(u, next);
          SetIP(u, next);
          return {end, u.Phi2(u.i64, st[1], pre, out, go_end)};
        });
    Ret(u, res[1]);
    close_fn(b);
    return true;
  }

  // Path C: [narrow lanes | <W x i64> lanes] + scalar tail.
  Val* start = u.I64(0);
  std::pair<Val*, Val*> at{u.I64(0), u.I64(0)};
  if (simd_ok) {
    std::tie(start, at) =
        emit_simd_range(b, u.I64(0), b.count, u.I64(0), root_id, narrow,
                        lane_lo, lane_hi, narrow_fn, "es");
  }
  finish_rows(b, emit_rows(b, scalar_shape, start, b.count, at.first, at.second,
                           false, false, root_id, "es.sc"));
  close_fn(b);
  return true;
}

}  // namespace jit_detail
namespace {
constexpr std::array<const char*, JitEncodedCodecStage::kKernelCount>
    kEncCodecSyms{kEncDictU8Sym, kEncDictU16U32Sym, kEncDictProbeSym,
                  kEncFlUnpackSym, kEncRowRefSym};

CompiledModPtr EmitEncodedCodecModule(uint8_t kernel,
                                      jit_detail::JitCompileTier tier) {
  if (kernel >= JitEncodedCodecStage::kKernelCount) return nullptr;
  InitializeLlvm();
  const char* sym = kEncCodecSyms[kernel];
  IrUnit u(sym);
  CodegenBuilder cb(u);
  if (!cb.EmitEncodedCodecKernel(
          static_cast<JitEncodedCodecStage::Kernel>(kernel), tier)) {
    return nullptr;
  }
  return u.Compile(sym, tier);
}

LazyKernelFamily& EncodedCodecKernels() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const family =
      new LazyKernelFamily(kEncCodecSyms, EmitEncodedCodecModule,
                           jit_detail::JitCompileTier::kTierA);
  return *family;
}

}  // namespace
std::optional<JitEncodedCodecStage> JitEncodedCodecStage::Acquire(
    Kernel kernel) noexcept {
  const auto k = static_cast<uint8_t>(kernel);
  CompiledModPtr handle =
      EncodedCodecKernels().Acquire(k, /*allow_async_compile=*/true);
  void* fn =
      handle ? handle->Lookup<void*>(EncodedCodecKernels().Sym(k)) : nullptr;
  if (fn == nullptr) return std::nullopt;
  return JitEncodedCodecStage(std::move(handle), kernel, fn);
}

std::optional<JitEncodedStage> JitEncodedStage::Lookup(
    const LambScalar& program,
    std::span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
    const StageInputGuards* guards) noexcept {
  if (!JitInt64Kernels::Available() || jit_detail::IsJitProcessExiting() ||
      !ValidateEncodedProgram(program, read_specs)) {
    return std::nullopt;
  }
  try {
    const auto tier =
        jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
    string guard_bits;
    bool wp_all_unchecked = false;
    BuildEncodedGuardKey(program, is_filter, tier, guards, &guard_bits,
                         &wp_all_unchecked);
    EncStageCacheKey key{
        program,
        vector<StageProgram::EncodedReadSpec>(read_specs.begin(),
                                              read_specs.end()),
        is_filter,
        static_cast<uint8_t>((static_cast<unsigned>(tier) << 1U) |
                             (jit_detail::IsJitOptDisabled() ? 1U : 0U)),
        wp_all_unchecked,
        std::move(guard_bits)};
    auto handle = EncodedStageJitCache().Lookup(key);
    if (!handle) return std::nullopt;
    auto fn = handle->Lookup<DescRetFn>(kEncStageSym);
    if (!fn) return std::nullopt;
    return JitEncodedStage(std::move(handle), fn, read_specs.size(),
                           program.num_frame_slots, is_filter);
  } catch (...) {
    return std::nullopt;
  }
}

std::optional<JitEncodedStage> JitEncodedStage::Compile(
    const LambScalar& program,
    std::span<const StageProgram::EncodedReadSpec> read_specs, bool is_filter,
    const StageInputGuards* guards) noexcept {
  if (!JitInt64Kernels::Available() || jit_detail::IsJitProcessExiting() ||
      !ValidateEncodedProgram(program, read_specs)) {
    return std::nullopt;
  }
  try {
    const auto tier =
        jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
    string guard_bits;
    bool wp_all_unchecked = false;
    BuildEncodedGuardKey(program, is_filter, tier, guards, &guard_bits,
                         &wp_all_unchecked);
    const StageInputGuards* eff_guards =
        (!guard_bits.empty() || wp_all_unchecked) ? guards : nullptr;
    EncStageCacheKey key{
        program,
        vector<StageProgram::EncodedReadSpec>(read_specs.begin(),
                                              read_specs.end()),
        is_filter,
        static_cast<uint8_t>((static_cast<unsigned>(tier) << 1U) |
                             (jit_detail::IsJitOptDisabled() ? 1U : 0U)),
        wp_all_unchecked,
        std::move(guard_bits)};
    auto handle = EncodedStageJitCache().Lookup(key);
    if (!handle) {
      const auto& mem_budget = ProcessMemoryBudget::Global();
      const size_t col_limit = mem_budget.ColumnarPoolLimit();
      if ((col_limit != 0 &&
           col_limit < jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes) ||
          (mem_budget.Limit() != 0 &&
           mem_budget.Limit() <
               jit_detail::JitCacheRegistry::kMinGlobalBudgetBytes)) {
        return std::nullopt;
      }
      handle = EncodedStageJitCache().GetOrCompile(
          key,
          [&]() -> CompiledModPtr {
            InitializeLlvm();
            IrUnit u("tinylamb_encoded_stage");
            CodegenBuilder cb(u);
            if (!cb.EmitEncodedStage(program, read_specs, is_filter,
                                     kEncStageSym, tier, eff_guards,
                                     wp_all_unchecked)) {
              return nullptr;
            }
            return u.Compile("tinylamb_encoded_stage", tier);
          },
          [](const CompiledModPtr& m) noexcept {
            return m ? m->ChargedBytes() : size_t{0};
          });
      if (!handle) return std::nullopt;
    }
    auto fn = handle->Lookup<DescRetFn>(kEncStageSym);
    if (!fn) return std::nullopt;
    return JitEncodedStage(std::move(handle), fn, read_specs.size(),
                           program.num_frame_slots, is_filter);
  } catch (...) {
    return std::nullopt;
  }
}

#else
std::optional<JitEncodedCodecStage> JitEncodedCodecStage::Acquire(
    Kernel) noexcept {
  return std::nullopt;
}
std::optional<JitEncodedStage> JitEncodedStage::Lookup(
    const LambScalar&, std::span<const StageProgram::EncodedReadSpec>, bool,
    const StageInputGuards*) noexcept {
  return std::nullopt;
}
std::optional<JitEncodedStage> JitEncodedStage::Compile(
    const LambScalar&, std::span<const StageProgram::EncodedReadSpec>, bool,
    const StageInputGuards*) noexcept {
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
    const EncDictFilterDesc desc{code_bytes,
                                 codes,
                                 null_bm,
                                 sel,
                                 bitset,
                                 static_cast<uint64_t>(dict_size),
                                 static_cast<uint64_t>(count),
                                 out_rows};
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
                                static_cast<uint64_t>(p_dict_size),
                                heads,
                                static_cast<uint64_t>(heads_size),
                                static_cast<uint64_t>(begin),
                                static_cast<uint64_t>(begin + count),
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
    const EncFlUnpackDesc desc{packed,  bit_width, first_row,
                               base_u,  stride,    static_cast<uint64_t>(count),
                               out_vals};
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
        ref_bytes,   refs,           ref_null_bm, active_rows,
        target_data, target_null_bm, target_rows, static_cast<uint64_t>(count),
        out_vals,    out_nulls};
    CallJit(reinterpret_cast<DescVoidFn>(fn), &desc);
    return;
  }
#endif
  GatherRowRefFixed8TierC0(ref_bytes, refs, ref_null_bm, active_rows,
                           target_data, target_null_bm, target_rows, count,
                           out_vals, out_nulls);
}

bool JitEncodedStage::Run(std::span<const EncodedColRuntime> cols,
                          const int64_t* literals, const uint32_t* sel,
                          size_t count, uint32_t* out_rows, uint64_t* out_vals,
                          uint64_t* out_nulls,
                          size_t* out_count) const noexcept {
  if (out_count == nullptr || cols.size() != num_cols_) return false;
  if (count == 0) {
    *out_count = 0;
    return true;
  }
  if (!is_filter_ && out_nulls != nullptr) {
    std::fill_n(out_nulls, (count + 63U) / 64U, uint64_t{0});
  }
#ifdef TINYLAMB_HAS_LLVM
  if (fn_ != nullptr) {
    if (num_literals_ > 0U && literals == nullptr) return false;
    pin_->RecordExecution(count);
    const EncStageRunDesc desc{
        cols.data(), literals, sel,      static_cast<uint64_t>(count),
        out_rows,    out_vals, out_nulls};
    const uint64_t rc = CallJit(fn_, &desc);
    if (rc == UINT64_MAX) return false;
    *out_count = static_cast<size_t>(rc);
    return true;
  }
#endif
  (void)literals;
  (void)sel;
  (void)out_rows;
  (void)out_vals;
  return false;
}

std::optional<uint64_t> JitInt64Kernels::FilterDictCodesU8(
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
