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

#ifndef TINYLAMB_HAS_LLVM
optional<JitInt64Kernels> JitInt64Kernels::CompileSortStage(
    span<const JitSortKeySpec>) {
  return std::nullopt;
}

optional<JitInt64Kernels> JitInt64Kernels::LookupSortStage(
    span<const JitSortKeySpec>) {
  return std::nullopt;
}
#else
namespace {

string BuildSortCacheKey(span<const JitSortKeySpec> keys, JitCompileTier tier,
                         uint16_t prefer_w, bool include_row_offsets = true) {
  string key = string(include_row_offsets ? "SK;t=" : "SC;t=") + Str(tier) +
               ";no=" + (IsJitOptDisabled() ? '1' : '0') +
               ";pw=" + static_cast<char>('0' + PreferWidthCacheTag(prefer_w)) +
               ";";
  key.reserve(keys.size() * (include_row_offsets ? 18U : 12U) + 20U);
  for (const auto& k : keys) {
    key.append(Str(k.kind) + ":" + (k.ascending ? '1' : '0') +
               (k.nulls_first ? '1' : '0') + (k.nullable ? '1' : '0') + ":" +
               std::to_string(k.str_prefix_len));
    if (include_row_offsets) {
      key.append(":" + std::to_string(k.null_bit_index) + ":" +
                 std::to_string(k.row_byte_offset));
    }
    key.push_back(';');
  }
  return key;
}

size_t JitSortStrideBytes(JitSortKeyKind kind) noexcept {
  switch (kind) {
    case JitSortKeyKind::kNull:
      return 0;
    case JitSortKeyKind::kInt64:
    case JitSortKeyKind::kUint64:
    case JitSortKeyKind::kDate:
    case JitSortKeyKind::kTime:
    case JitSortKeyKind::kDouble:
    case JitSortKeyKind::kDec64:
      return 8;
    case JitSortKeyKind::kTimestamp:
    case JitSortKeyKind::kDatetime:
      return sizeof(TimestampValue);
    case JitSortKeyKind::kInterval:
      return sizeof(IntervalValue);
    case JitSortKeyKind::kVarChar:
    case JitSortKeyKind::kBytes:
      return sizeof(StringSlice);
  }
  return 0;
}

// ---------------------------------------------------------------------------
// Unified LambSSA Builders for K15 Sort & Top-N Fence Kernels
// ---------------------------------------------------------------------------

SsaValueId EmitBigEndianSsa(LambSsaBuilder& b, SsaValueId v) {
  const SsaType ty = b.Program().insts[v].type;
  if constexpr (std::endian::native == std::endian::big) return v;
  if (ty.ScalarBits() <= 8U) return v;
  return b.ByteSwap(v);
}

// Order-preserving unsigned image of a 64-bit cell (scalar or <W x i64>).
// NaN sorts first and -0.0 equals +0.0.
SsaValueId EmitSortable64Ssa(LambSsaBuilder& b, JitSortKeyKind kind,
                             SsaValueId raw) {
  const uint8_t w = b.Program().insts[raw].type.lanes;
  if (kind == JitSortKeyKind::kUint64) return raw;
  const SsaValueId sign =
      b.ConstI64(static_cast<int64_t>(uint64_t{1} << 63U), w);
  if (kind != JitSortKeyKind::kDouble) return b.Xor(raw, sign);
  const SsaValueId zero = b.ConstI64(0, w);
  const SsaValueId exp_m = b.ConstI64(0x7ff0000000000000LL, w);
  const SsaValueId frac_m = b.ConstI64(0x000fffffffffffffLL, w);
  const SsaValueId is_nan =
      b.And(b.ICmp(SsaCmpPred::kEq, b.And(raw, exp_m), exp_m),
            b.ICmp(SsaCmpPred::kNe, b.And(raw, frac_m), zero));
  const SsaValueId bits =
      b.Select(b.ICmp(SsaCmpPred::kEq, raw, sign), zero, raw);
  const SsaValueId flip =
      b.Select(b.ICmp(SsaCmpPred::kSLt, bits, zero), b.ConstI64(-1LL, w), sign);
  return b.Select(is_nan, zero, b.Xor(bits, flip));
}

SsaValueId EmitSortDirectionSsa(LambSsaBuilder& b, SsaValueId image,
                                SsaValueId ascending,
                                optional<bool> const_asc = std::nullopt) {
  if (const_asc.has_value()) {
    return *const_asc ? image : b.Not(image);
  }
  return b.Select(ascending, image, b.Not(image));
}

struct SortWord {
  uint32_t offset;
  JitSortKeyKind order;
  bool is_i32{false};
};

span<const SortWord> SortWordsOf(JitSortKeyKind kind) {
  using enum JitSortKeyKind;
  static_assert(offsetof(TimestampValue, seconds) == 0 &&
                offsetof(TimestampValue, nanos) == 8 &&
                sizeof(TimestampValue) == 16);
  static_assert(offsetof(IntervalValue, months) == 0 &&
                offsetof(IntervalValue, days) == 8 &&
                offsetof(IntervalValue, nanos) == 16 &&
                sizeof(IntervalValue) == 24);
  static constexpr array<SortWord, 1> kSigned{{{0, kInt64}}};
  static constexpr array<SortWord, 1> kUnsigned{{{0, kUint64}}};
  static constexpr array<SortWord, 1> kReal{{{0, kDouble}}};
  static constexpr array<SortWord, 2> kInstant{
      {{0, kInt64}, {8, kUint64, true}}};
  static constexpr array<SortWord, 3> kSpan{
      {{0, kInt64}, {8, kInt64}, {16, kInt64}}};
  switch (kind) {
    case kInt64:
    case kDate:
    case kTime:
    case kDec64:
      return kSigned;
    case kUint64:
      return kUnsigned;
    case kDouble:
      return kReal;
    case kTimestamp:
    case kDatetime:
      return kInstant;
    case kInterval:
      return kSpan;
    case kNull:
    case kVarChar:
    case kBytes:
      break;
  }
  return {};
}

SsaValueId EmitSortWordSsa(LambSsaBuilder& b, const SortWord& w,
                           SsaValueId cell) {
  const SsaValueId p =
      w.offset == 0 ? cell : b.Gep(cell, b.ConstI64(w.offset), 1);
  const SsaValueId v = b.Load(p, w.is_i32 ? SsaType::U32() : SsaType::I64(), 1);
  return w.is_i32 ? v : EmitSortable64Ssa(b, w.order, v);
}

struct SortKeySinkSsa {
  LambSsaBuilder& b;
  SsaValueId dst;
  SsaValueId write_cond;  // kInvalidSsaValue => always write
  SsaValueId fence;       // kInvalidSsaValue => no comparison

  SsaValueId Put(SsaValueId v, SsaValueId off, SsaValueId state) const {
    const SsaValueId be = EmitBigEndianSsa(b, v);
    const SsaValueId dp = b.Gep(dst, off, 1);
    if (write_cond == kInvalidSsaValue) {
      b.Store(dp, be, 1);
    } else {
      auto ih = b.BeginIf("sk.st", write_cond);
      b.Store(dp, be, 1);
      b.EndIf(ih);
    }
    if (fence == kInvalidSsaValue) return state;
    const SsaType vty = b.Program().insts[v].type;
    const SsaValueId f =
        EmitBigEndianSsa(b, b.Load(b.Gep(fence, off, 1), vty, 1));
    const SsaValueId c0 = b.ConstU8(0);
    const SsaValueId cmp =
        b.Select(b.ICmp(SsaCmpPred::kULt, v, f), b.ConstU8(1),
                 b.Select(b.ICmp(SsaCmpPred::kULt, f, v), b.ConstU8(2), c0));
    return b.Select(b.ICmp(SsaCmpPred::kEq, state, c0), cmp, state);
  }
};

struct SortKeyStepStateSsa {
  SsaValueId state;   // u8: 0 equal, 1 less, 2 greater
  SsaValueId row_tb;  // u8: truncated / embedded NUL tiebreak flag
};

struct SortKeyIrSsa {
  optional<JitSortKeyKind> fixed_kind;
  optional<uint64_t> fixed_payload;
  optional<bool> fixed_asc;
  optional<bool> fixed_nullable;
  optional<size_t> fixed_index;
  SsaValueId index{kInvalidSsaValue};
  SsaValueId kind{kInvalidSsaValue};
  SsaValueId ascending{kInvalidSsaValue};
  SsaValueId nulls_first{kInvalidSsaValue};
  SsaValueId nullable{kInvalidSsaValue};
  SsaValueId payload{kInvalidSsaValue};
  SsaValueId stride{kInvalidSsaValue};
  SsaValueId null_bit{kInvalidSsaValue};
  SsaValueId row_off{kInvalidSsaValue};
  SsaValueId key_off{kInvalidSsaValue};

  static constexpr size_t kFields = 9;
  static array<uint32_t, kFields> Encode(const JitSortKeySpec& s,
                                         size_t key_off) {
    return {
        static_cast<uint32_t>(s.kind),
        uint32_t{s.ascending},
        uint32_t{s.nulls_first},
        uint32_t{s.nullable},
        static_cast<uint32_t>(SortKeyPayloadBytes(s.kind, s.str_prefix_len)),
        static_cast<uint32_t>(JitSortStrideBytes(s.kind)),
        s.null_bit_index,
        static_cast<uint32_t>(s.row_byte_offset),
        static_cast<uint32_t>(key_off)};
  }

  static SortKeyIrSsa Fixed(LambSsaBuilder& b, size_t k,
                            const JitSortKeySpec& s, size_t key_off) {
    const auto enc = Encode(s, key_off);
    return {
        .fixed_kind = s.kind,
        .fixed_payload = enc[4],
        .fixed_asc = s.ascending,
        .fixed_nullable = s.nullable,
        .fixed_index = k,
        .index = b.ConstI64(static_cast<int64_t>(k)),
        .kind = b.ConstI64(enc[0]),
        .ascending = b.ConstBool(s.ascending),
        .nulls_first = b.ConstBool(s.nulls_first),
        .nullable = b.ConstBool(s.nullable),
        .payload = b.ConstI64(enc[4]),
        .stride = b.ConstI64(enc[5]),
        .null_bit = b.ConstI64(enc[6]),
        .row_off = b.ConstI64(enc[7]),
        .key_off = b.ConstI64(enc[8]),
    };
  }

  static SortKeyIrSsa FromTable(LambSsaBuilder& b, SsaValueId table_ptr,
                                SsaValueId k) {
    const SsaValueId row = b.Gep(table_ptr, k, kFields * sizeof(uint32_t));
    auto get = [&](size_t i) {
      return b.ZExt(
          b.LoadAt(row, b.ConstI64(static_cast<int64_t>(i)), SsaType::U32(), 4),
          SsaType::I64());
    };
    const SsaValueId c0 = b.ConstI64(0);
    auto flag = [&](size_t i) { return b.ICmp(SsaCmpPred::kNe, get(i), c0); };
    SortKeyIrSsa out{};
    out.index = k;
    out.kind = get(0);
    out.ascending = flag(1);
    out.nulls_first = flag(2);
    out.nullable = flag(3);
    out.payload = get(4);
    out.stride = get(5);
    out.null_bit = get(6);
    out.row_off = get(7);
    out.key_off = get(8);
    return out;
  }
};

SortKeyStepStateSsa EmitSortKeySsa(const SortKeySinkSsa& sink,
                                   const SortKeyIrSsa& key, SsaValueId cell,
                                   SsaValueId is_null, SortKeyStepStateSsa st,
                                   bool track_tb) {
  using enum JitSortKeyKind;
  static_assert(offsetof(StringSlice, length) == 0 &&
                offsetof(StringSlice, prefix) == 4 &&
                offsetof(StringSlice, tail) == 8 && sizeof(StringSlice) == 16);
  LambSsaBuilder& b = sink.b;
  const SsaValueId c0 = b.ConstI64(0);
  auto is_kind = [&](JitSortKeyKind k) {
    return b.ICmp(SsaCmpPred::kEq, key.kind,
                  b.ConstI64(static_cast<int64_t>(k)));
  };
  const SsaValueId is_var = key.fixed_kind.has_value()
                                ? b.ConstBool(*key.fixed_kind == kVarChar ||
                                              *key.fixed_kind == kBytes)
                                : b.Or(is_kind(kVarChar), is_kind(kBytes));

  auto put_null_tag = [&]() -> SortKeyStepStateSsa {
    const SsaValueId tag =
        b.Select(is_null, b.Select(key.nulls_first, b.ConstU8(0), b.ConstU8(2)),
                 b.ConstU8(1));
    return {sink.Put(tag, key.key_off, st.state), st.row_tb};
  };
  if (key.fixed_nullable.has_value()) {
    if (*key.fixed_nullable) st = put_null_tag();
  } else {
    auto ih = b.BeginIf("sk.tag", key.nullable,
                        std::array{SsaType::U8(), SsaType::U8()});
    const auto nt = put_null_tag();
    b.BeginElse(ih, std::array{nt.state, nt.row_tb});
    const auto out = b.EndIf(ih, std::array{st.state, st.row_tb});
    st = {out[0], out[1]};
  }

  const SsaValueId off =
      key.fixed_nullable.has_value()
          ? (*key.fixed_nullable
                 ? b.Add(key.key_off, b.ConstI64(1), SsaCheckMode::kNuw)
                 : key.key_off)
          : b.Add(key.key_off, b.ZExt(key.nullable, SsaType::I64()),
                  SsaCheckMode::kNuw);

  auto byte_loop = [&](const char* tag, SortKeyStepStateSsa init,
                       auto&& step) -> SortKeyStepStateSsa {
    auto lh =
        b.BeginLoop(SsaRegionKind::kLoopVec, tag, c0, key.payload,
                    std::array{init.state, init.row_tb}, 1, 0, 0, true, true);
    const SortKeyStepStateSsa n = step(lh.iv, {lh.carried[0], lh.carried[1]});
    const auto out = b.EndLoop(lh, std::array{n.state, n.row_tb});
    return {out[0], out[1]};
  };

  auto put_null = [&]() -> SortKeyStepStateSsa {
    const SsaValueId pad = b.Select(b.And(is_var, b.Not(key.ascending)),
                                    b.ConstU8(0xff), b.ConstU8(0));
    if (!key.fixed_payload.has_value()) {
      return byte_loop("sk.np", st, [&](SsaValueId bi, SortKeyStepStateSsa s) {
        return SortKeyStepStateSsa{
            sink.Put(pad, b.Add(off, bi, SsaCheckMode::kNuw), s.state),
            s.row_tb};
      });
    }
    SortKeyStepStateSsa s = st;
    const uint64_t n = *key.fixed_payload;
    for (uint64_t pos = 0; pos < n;) {
      const uint64_t w = std::min<uint64_t>(8U, std::bit_floor(n - pos));
      const SsaType wty = w == 1U   ? SsaType::U8()
                          : w == 2U ? SsaType::U16()
                          : w == 4U ? SsaType::U32()
                                    : SsaType::U64();
      const SsaValueId val = w == 1U ? pad : b.SExt(pad, wty);
      s.state = sink.Put(val, b.Add(off, b.ConstI64(static_cast<int64_t>(pos))),
                         s.state);
      pos += w;
    }
    return s;
  };

  auto put_words = [&](JitSortKeyKind kind) -> SortKeyStepStateSsa {
    SortKeyStepStateSsa s = st;
    for (const SortWord& w : SortWordsOf(kind)) {
      const SsaValueId dir = EmitSortDirectionSsa(
          b, EmitSortWordSsa(b, w, cell), key.ascending, key.fixed_asc);
      s.state = sink.Put(dir, b.Add(off, b.ConstI64(w.offset)), s.state);
    }
    return s;
  };

  auto put_string = [&]() -> SortKeyStepStateSsa {
    const SsaValueId len =
        b.ZExt(b.Load(cell, SsaType::U32(), 1), SsaType::I64());
    SortKeyStepStateSsa s = st;
    if (track_tb) {
      s.row_tb = b.Or(
          s.row_tb,
          b.ZExt(b.ICmp(SsaCmpPred::kULt, key.payload, len), SsaType::U8()));
    }
    if (key.fixed_payload.has_value() && *key.fixed_payload == 0U) return s;
    const uint8_t cell_alias = b.Program().insts[cell].type.alias_set;
    auto ih_sp = b.BeginIf(
        "sk.sp",
        b.ICmp(SsaCmpPred::kULe, len, b.ConstI64(StringSlice::kInlineLimit)),
        std::array{SsaType::Ptr(cell_alias)});
    const SsaValueId inl_p = b.Gep(cell, b.ConstI64(4), 1);
    b.BeginElse(ih_sp, std::array{inl_p});
    const SsaValueId ext_p =
        b.Load(b.Gep(cell, b.ConstI64(8), 1), SsaType::Ptr(cell_alias), 1);
    const SsaValueId data = b.EndIf(ih_sp, std::array{ext_p})[0];

    const bool readable = key.fixed_payload.has_value() &&
                          *key.fixed_payload <= StringSlice::kInlineLimit;
    return byte_loop("sk.sl", s, [&](SsaValueId bi, SortKeyStepStateSsa n) {
      const SsaValueId in_range = b.ICmp(SsaCmpPred::kULt, bi, len);
      SsaValueId ch = kInvalidSsaValue;
      if (readable) {
        ch = b.Load(b.Gep(data, bi, 1), SsaType::U8(), 1);
      } else {
        auto ih_sb = b.BeginIf("sk.sb", in_range, std::array{SsaType::U8()});
        const SsaValueId lv = b.Load(b.Gep(data, bi, 1), SsaType::U8(), 1);
        b.BeginElse(ih_sb, std::array{lv});
        ch = b.EndIf(ih_sb, std::array{b.ConstU8(0)})[0];
      }
      if (track_tb) {
        n.row_tb = b.Or(
            n.row_tb,
            b.ZExt(b.And(in_range, b.ICmp(SsaCmpPred::kEq, ch, b.ConstU8(0))),
                   SsaType::U8()));
      }
      n.state =
          sink.Put(EmitSortDirectionSsa(b, ch, key.ascending, key.fixed_asc),
                   b.Add(off, bi, SsaCheckMode::kNuw), n.state);
      return n;
    });
  };

  auto put_value = [&](JitSortKeyKind kind) -> SortKeyStepStateSsa {
    return kind == kVarChar || kind == kBytes ? put_string() : put_words(kind);
  };

  if (key.fixed_kind == kNull) return st;

  auto ih_v =
      b.BeginIf("sk.v", is_null, std::array{SsaType::U8(), SsaType::U8()});
  const auto null_s = put_null();
  b.BeginElse(ih_v, std::array{null_s.state, null_s.row_tb});

  SortKeyStepStateSsa val_s = st;
  if (key.fixed_kind.has_value()) {
    val_s = put_value(*key.fixed_kind);
  } else {
    // 6-way dispatch across distinct encodings for table-driven 3+ key mode.
    const SsaValueId is_i64 = b.Or(b.Or(is_kind(kInt64), is_kind(kDate)),
                                   b.Or(is_kind(kTime), is_kind(kDec64)));
    auto ih0 =
        b.BeginIf("sk.k0", is_i64, std::array{SsaType::U8(), SsaType::U8()});
    const auto r0 = put_words(kInt64);
    b.BeginElse(ih0, std::array{r0.state, r0.row_tb});

    auto ih1 = b.BeginIf("sk.k1", is_kind(kUint64),
                         std::array{SsaType::U8(), SsaType::U8()});
    const auto r1 = put_words(kUint64);
    b.BeginElse(ih1, std::array{r1.state, r1.row_tb});

    auto ih2 = b.BeginIf("sk.k2", is_kind(kDouble),
                         std::array{SsaType::U8(), SsaType::U8()});
    const auto r2 = put_words(kDouble);
    b.BeginElse(ih2, std::array{r2.state, r2.row_tb});

    auto ih3 = b.BeginIf("sk.k3", b.Or(is_kind(kDatetime), is_kind(kTimestamp)),
                         std::array{SsaType::U8(), SsaType::U8()});
    const auto r3 = put_words(kTimestamp);
    b.BeginElse(ih3, std::array{r3.state, r3.row_tb});

    auto ih4 = b.BeginIf("sk.k4", is_kind(kInterval),
                         std::array{SsaType::U8(), SsaType::U8()});
    const auto r4 = put_words(kInterval);
    b.BeginElse(ih4, std::array{r4.state, r4.row_tb});

    auto ih5 =
        b.BeginIf("sk.k5", is_var, std::array{SsaType::U8(), SsaType::U8()});
    const auto r5 = put_string();
    b.BeginElse(ih5, std::array{r5.state, r5.row_tb});
    const auto o5 = b.EndIf(ih5, std::array{st.state, st.row_tb});
    const auto o4 = b.EndIf(ih4, o5);
    const auto o3 = b.EndIf(ih3, o4);
    const auto o2 = b.EndIf(ih2, o3);
    const auto o1 = b.EndIf(ih1, o2);
    const auto o0 = b.EndIf(ih0, o1);
    val_s = {o0[0], o0[1]};
  }
  const auto merged = b.EndIf(ih_v, std::array{val_s.state, val_s.row_tb});
  return {merged[0], merged[1]};
}

bool IsSimdFixed8SortKey(const JitSortKeySpec& spec) noexcept {
  return !spec.nullable && SortWordsOf(spec.kind).size() == 1U;
}

// Builds `tinylamb_sort_cmp_rows(lhs, rhs) -> i32` via `LambSsaProgram`.
LambSsaProgram BuildSortCompareRowsSsa(span<const JitSortKeySpec> keys) {
  LambSsaBuilder b("tinylamb_sort_cmp_rows", SsaType::I32(),
                   "tinylamb.sort_cmp");
  const SsaValueId lhs = b.AddParam(SsaParam{
      .name = "lhs",
      .type = SsaType::Ptr(),
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId rhs = b.AddParam(SsaParam{
      .name = "rhs",
      .type = SsaType::Ptr(),
      .readonly = true,
      .nocapture = true,
  });
  const uint32_t memcmp_spec = b.AddCallSpec(SsaExternalCallSpec{
      .name = "TinylambMemcmp",
      .fallback_name = "",
      .ret_type = SsaType::I32(),
      .arg_types = {SsaType::Ptr(), SsaType::Ptr(), SsaType::I64()},
      .readonly = true,
      .no_sync_no_free = true,
      .readonly_args = {0, 1},
      .nonnull_args = {},
  });

  const SsaValueId c_zero32 = b.ConstI32(0);
  const SsaValueId c_neg1 = b.ConstI32(-1);
  const SsaValueId c_pos1 = b.ConstI32(1);
  auto decide = [&](SsaValueId differ, SsaValueId less, bool forward) {
    auto ih = b.BeginIf("sc.diff", differ);
    b.Return(forward ? b.Select(less, c_neg1, c_pos1)
                     : b.Select(less, c_pos1, c_neg1));
    b.EndIf(ih);
  };

  auto ih_same = b.BeginIf("sc.same", b.ICmp(SsaCmpPred::kEq, lhs, rhs));
  b.Return(c_zero32);
  b.EndIf(ih_same);

  for (const JitSortKeySpec& spec : keys) {
    if (spec.kind == JitSortKeyKind::kNull) continue;
    auto emit_key_values = [&]() {
      auto at = [&](SsaValueId row, uint64_t off) {
        const uint64_t total = spec.row_byte_offset + off;
        return total == 0 ? row : b.Gep(row, b.ConstI64(total), 1);
      };
      auto compare = [&](SsaValueId av, SsaValueId bv) {
        decide(b.ICmp(SsaCmpPred::kNe, av, bv),
               b.ICmp(SsaCmpPred::kULt, av, bv), spec.ascending);
      };
      for (const SortWord& w : SortWordsOf(spec.kind)) {
        compare(EmitSortWordSsa(b, w, at(lhs, 0)),
                EmitSortWordSsa(b, w, at(rhs, 0)));
      }
      if (spec.kind == JitSortKeyKind::kVarChar ||
          spec.kind == JitSortKeyKind::kBytes) {
        const SsaValueId ll = b.Load(at(lhs, 0), SsaType::U32(), 1);
        const SsaValueId lr = b.Load(at(rhs, 0), SsaType::U32(), 1);
        auto big = [&](SsaType ty, SsaValueId row, uint64_t off) {
          return EmitBigEndianSsa(b, b.Load(at(row, off), ty, 1));
        };
        compare(big(SsaType::U32(), lhs, 4), big(SsaType::U32(), rhs, 4));
        const SsaValueId inl_lim =
            b.ConstI(SsaType::U32(), StringSlice::kInlineLimit);
        auto is_inl = [&](SsaValueId len) {
          return b.ICmp(SsaCmpPred::kULe, len, inl_lim);
        };
        auto ih_inl = b.BeginIf("sc.inl", b.And(is_inl(ll), is_inl(lr)));
        compare(big(SsaType::U64(), lhs, 8), big(SsaType::U64(), rhs, 8));
        b.BeginElse(ih_inl);
        const SsaValueId common =
            b.Select(b.ICmp(SsaCmpPred::kULe, ll, lr), ll, lr);
        auto ih_mc = b.BeginIf(
            "sc.mc",
            b.ICmp(SsaCmpPred::kULt, b.ConstI(SsaType::U32(), 4), common));
        auto data = [&](SsaValueId row, SsaValueId len) {
          auto ih_d =
              b.BeginIf("sc.d", is_inl(len), std::array{SsaType::Ptr()});
          b.BeginElse(ih_d, std::array{at(row, 4)});
          const SsaValueId ext = b.Load(at(row, 8), SsaType::Ptr(), 1);
          const SsaValueId p = b.EndIf(ih_d, std::array{ext})[0];
          return b.Gep(p, b.ConstI64(4), 1);
        };
        const SsaValueId dl = data(lhs, ll);
        const SsaValueId dr = data(rhs, lr);
        const SsaValueId mc = b.CallBc(
            memcmp_spec,
            std::array{dl, dr,
                       b.ZExt(b.Sub(common, b.ConstI(SsaType::U32(), 4)),
                              SsaType::I64())});
        decide(b.ICmp(SsaCmpPred::kNe, mc, c_zero32),
               b.ICmp(SsaCmpPred::kSLt, mc, c_zero32), spec.ascending);
        b.EndIf(ih_mc);
        b.EndIf(ih_inl);
        compare(ll, lr);
      }
    };

    if (spec.nullable) {
      auto is_null = [&](SsaValueId row) {
        const SsaValueId byte =
            b.Load(b.Gep(row, b.ConstI64(spec.null_bit_index >> 3U), 1),
                   SsaType::U8(), 1);
        return b.Trunc(b.LShr(b.ZExt(byte, SsaType::I64()),
                              b.ConstI64(spec.null_bit_index & 7U)),
                       SsaType::Bool());
      };
      const SsaValueId nl = is_null(lhs);
      const SsaValueId nr = is_null(rhs);
      decide(b.ICmp(SsaCmpPred::kNe, nl, nr), nl, spec.nulls_first);
      auto ih_bv = b.BeginIf("sc.bv", b.Not(nl));
      emit_key_values();
      b.EndIf(ih_bv);
    } else {
      emit_key_values();
    }
  }
  b.Return(c_zero32);
  return std::move(b).Finish();
}

// Builds `kNormCols` / `kNormRows` / `kFenceCols` / `kCmpRows` as a unified
// `LambSsaProgram`.
optional<LambSsaProgram> BuildSortStageSsa(
    span<const JitSortKeySpec> keys, const SortKeyLayout& layout,
    JitInt64Kernels::Impl::SortStageVariant variant, uint8_t simd_w,
    uint16_t prefer_vec_width) {
  using enum JitInt64Kernels::Impl::SortStageVariant;
  using Desc = JitInt64Kernels::Impl::SortColDesc;
  if (!layout.Valid() || keys.size() != layout.key_count) return std::nullopt;
  if (variant == kCmpRows) {
    auto p = BuildSortCompareRowsSsa(keys);
    p.prefer_vec_width = prefer_vec_width;
    return p;
  }

  const bool from_rows = variant == kNormRows;
  const bool fencing = variant == kFenceCols;
  const bool table_driven = keys.size() >= 3U;

  struct SourceSsa {
    SsaValueId row{kInvalidSsaValue};
    SsaValueId desc{kInvalidSsaValue};
    SsaValueId val_arr{kInvalidSsaValue};
    SsaValueId null_arr{kInvalidSsaValue};
    SsaValueId const_mask{kInvalidSsaValue};
    SsaValueId const_null_mask{kInvalidSsaValue};
    vector<SsaValueId> vals;
    vector<SsaValueId> nulls;
  };
  auto columns_of = [&](LambSsaBuilder& b, SsaValueId desc) {
    SourceSsa src{};
    src.desc = desc;
    src.val_arr = b.DescLoad(desc, offsetof(Desc, col_vals), SsaType::Ptr());
    src.null_arr = b.DescLoad(desc, offsetof(Desc, col_nulls), SsaType::Ptr());
    src.const_mask =
        b.DescLoad(desc, offsetof(Desc, const_mask), SsaType::I64());
    src.const_null_mask =
        b.DescLoad(desc, offsetof(Desc, const_null_mask), SsaType::I64());
    if (keys.size() > 2U) return src;
    for (size_t k = 0; k < keys.size(); ++k) {
      const SsaValueId ki = b.ConstI64(static_cast<int64_t>(k));
      src.vals.push_back(b.LoadAt(src.val_arr, ki, SsaType::Ptr(), 8));
      if (keys[k].nullable) {
        auto ih = b.BeginIf("sk.hn", b.IsNullPtr(src.null_arr),
                            std::array{SsaType::Ptr()});
        b.BeginElse(ih, std::array{b.ConstNullPtr()});
        const SsaValueId np = b.LoadAt(src.null_arr, ki, SsaType::Ptr(), 8);
        src.nulls.push_back(b.EndIf(ih, std::array{np})[0]);
      } else {
        src.nulls.push_back(b.ConstNullPtr());
      }
    }
    return src;
  };

  auto resolve = [&](LambSsaBuilder& b, const SourceSsa& src,
                     const SortKeyIrSsa& key, SsaValueId phys,
                     SsaValueId row_null) -> pair<SsaValueId, SsaValueId> {
    const SsaValueId untyped =
        key.fixed_kind.has_value()
            ? b.ConstBool(*key.fixed_kind == JitSortKeyKind::kNull)
            : b.ICmp(SsaCmpPred::kEq, key.kind,
                     b.ConstI64(static_cast<int64_t>(JitSortKeyKind::kNull)));
    const SsaValueId maybe_null = b.And(key.nullable, b.Not(untyped));
    if (src.row != kInvalidSsaValue) {
      SsaValueId bit_null = b.ConstBool(false);
      if (!key.fixed_nullable.has_value() || *key.fixed_nullable) {
        auto ih = b.BeginIf("sk.rn", maybe_null, std::array{SsaType::Bool()});
        const SsaValueId byte =
            b.Load(b.Gep(src.row, b.LShr(key.null_bit, b.ConstI64(3)), 1),
                   SsaType::U8(), 1);
        const SsaValueId bv =
            b.Trunc(b.LShr(b.ZExt(byte, SsaType::I64()),
                           b.And(key.null_bit, b.ConstI64(7))),
                    SsaType::Bool());
        b.BeginElse(ih, std::array{bv});
        bit_null = b.EndIf(ih, std::array{b.ConstBool(false)})[0];
      }
      return {b.Gep(src.row, key.row_off, 1), b.Or(untyped, bit_null)};
    }
    auto flag = [&](SsaValueId mask) {
      return b.Trunc(b.LShr(mask, key.index), SsaType::Bool());
    };
    const bool hoisted = key.fixed_index.has_value() && !src.vals.empty();
    const SsaValueId is_const = flag(src.const_mask);
    auto ih_cn =
        b.BeginIf("sk.cn", b.And(maybe_null, b.Not(b.Or(row_null, is_const))),
                  std::array{SsaType::Bool()});
    SsaValueId bm = kInvalidSsaValue;
    if (hoisted) {
      bm = src.nulls[*key.fixed_index];
    } else {
      auto ih_cna = b.BeginIf("sk.cna", b.IsNullPtr(src.null_arr),
                              std::array{SsaType::Ptr()});
      b.BeginElse(ih_cna, std::array{b.ConstNullPtr()});
      const SsaValueId lp =
          b.LoadAt(src.null_arr, key.index, SsaType::Ptr(), 8);
      bm = b.EndIf(ih_cna, std::array{lp})[0];
    }
    const SsaValueId nb = b.LoadBit(bm, phys, 1, /*maybe_absent=*/true);
    b.BeginElse(ih_cn, std::array{nb});
    const SsaValueId flat_null =
        b.EndIf(ih_cn, std::array{b.ConstBool(false)})[0];
    const SsaValueId is_null =
        b.Or(b.Or(untyped, row_null),
             b.Or(flat_null, b.And(is_const, flag(src.const_null_mask))));
    SsaValueId base = kInvalidSsaValue;
    if (key.fixed_kind.has_value() &&
        *key.fixed_kind != JitSortKeyKind::kNull) {
      base = hoisted ? src.vals[*key.fixed_index]
                     : b.LoadAt(src.val_arr, key.index, SsaType::Ptr(), 8);
    } else {
      auto ih_cb = b.BeginIf("sk.cb", untyped, std::array{SsaType::Ptr()});
      b.BeginElse(ih_cb, std::array{b.ConstNullPtr()});
      const SsaValueId bp =
          hoisted ? src.vals[*key.fixed_index]
                  : b.LoadAt(src.val_arr, key.index, SsaType::Ptr(), 8);
      base = b.EndIf(ih_cb, std::array{bp})[0];
    }
    const SsaValueId off = b.Select(b.Or(is_const, is_null), b.ConstI64(0),
                                    b.Mul(phys, key.stride));
    return {b.Gep(base, off, 1), is_null};
  };

  auto step_key = [&](LambSsaBuilder& b, const SourceSsa& src,
                      const SortKeyIrSsa& key, SsaValueId phys,
                      SsaValueId row_null, SsaValueId dst, SsaValueId fence,
                      SortKeyStepStateSsa st) {
    const auto [cell, is_null] = resolve(b, src, key, phys, row_null);
    const SortKeySinkSsa sink{
        b, dst, fencing ? b.IsNotNullPtr(dst) : kInvalidSsaValue, fence};
    return EmitSortKeySsa(sink, key, cell, is_null, st,
                          layout.has_variable_len);
  };

  // Prepare top-level builder.
  const char* fn_name = fencing     ? "tinylamb_sort_fence_cols"
                        : from_rows ? "tinylamb_sort_norm_rows"
                                    : "tinylamb_sort_norm_cols";
  LambSsaBuilder b(fn_name, SsaType::I64(), "tinylamb.sort_stage");
  b.Program().prefer_vec_width = prefer_vec_width;

  // Constant key table for 3+ keys (shared with internal helpers).
  uint32_t table_idx = 0;
  if (table_driven) {
    vector<uint32_t> words;
    words.reserve(keys.size() * SortKeyIrSsa::kFields);
    for (size_t k = 0; k < keys.size(); ++k) {
      const auto enc = SortKeyIrSsa::Encode(keys[k], layout.offsets[k]);
      words.insert(words.end(), enc.begin(), enc.end());
    }
    table_idx = b.AddConstTable("tinylamb_sort_keys", std::move(words));
  }

  // Helper 0 (3+ keys): `tinylamb_sort_enc_key(row|desc, dst, phys, packed)`.
  uint32_t key_fn_idx = UINT32_MAX;
  if (table_driven) {
    LambSsaBuilder hb("tinylamb_sort_enc_key", SsaType::I64(),
                      "tinylamb.sort_key");
    hb.Program().is_internal = true;
    hb.Program().no_inline = true;
    hb.Program().preserve_most = true;
    const SsaValueId p0 = hb.AddParam(SsaParam{
        .name = "src",
        .type = SsaType::Ptr(),
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId p1 = hb.AddParam(SsaParam{
        .name = "dst",
        .type = SsaType::Ptr(),
        .writeonly = true,
        .nocapture = true,
    });
    const SsaValueId p2 =
        hb.AddParam(SsaParam{.name = "phys", .type = SsaType::I64()});
    const SsaValueId packed =
        hb.AddParam(SsaParam{.name = "packed", .type = SsaType::I64()});
    auto bits = [&](uint64_t shift, uint64_t mask) {
      return hb.And(hb.LShr(packed, hb.ConstI64(static_cast<int64_t>(shift))),
                    hb.ConstI64(static_cast<int64_t>(mask)));
    };
    SourceSsa src{};
    if (from_rows) {
      src.row = p0;
    } else {
      src = columns_of(hb, p0);
    }
    const SsaValueId tbl = hb.ConstTablePtr(table_idx);
    const SortKeyIrSsa kir =
        SortKeyIrSsa::FromTable(hb, tbl, bits(0, UINT32_MAX));
    const SsaValueId fence =
        fencing ? hb.DescLoad(p0, offsetof(Desc, fence_key), SsaType::Ptr())
                : kInvalidSsaValue;
    const auto st = step_key(
        hb, src, kir, p2, hb.ICmp(SsaCmpPred::kNe, bits(32, 1), hb.ConstI64(0)),
        p1, fence,
        {hb.Trunc(bits(34, 3), SsaType::U8()),
         hb.Trunc(bits(33, 1), SsaType::U8())});
    hb.Return(
        hb.Or(hb.ZExt(st.state, SsaType::I64()),
              hb.Shl(hb.ZExt(st.row_tb, SsaType::I64()), hb.ConstI64(8))));
    key_fn_idx = b.AddHelper(std::move(hb).Finish());
  }

  // Encodes one row with optional early-exit callback (used by fence mode).
  auto encode_row = [&](LambSsaBuilder& eb, const SourceSsa& src,
                        SsaValueId phys, SsaValueId row_null, SsaValueId dst,
                        SsaValueId fence, SsaValueId tb0,
                        auto&& after_key) -> SortKeyStepStateSsa {
    SortKeyStepStateSsa st{eb.ConstU8(0), tb0};
    if (!table_driven) {
      for (size_t k = 0; k < keys.size(); ++k) {
        st = step_key(eb, src,
                      SortKeyIrSsa::Fixed(eb, k, keys[k], layout.offsets[k]),
                      phys, row_null, dst, fence, st);
        if (k + 1U < keys.size()) after_key(st);
      }
      return st;
    }
    auto kl =
        eb.BeginLoop(SsaRegionKind::kLoopVec, "sk.k", eb.ConstI64(0),
                     eb.ConstI64(static_cast<int64_t>(keys.size())),
                     std::array{st.state, st.row_tb}, 1, 0, 0, true, true);
    const SsaValueId packed = eb.Or(
        eb.Or(kl.iv,
              eb.Shl(eb.ZExt(row_null, SsaType::I64()), eb.ConstI64(32))),
        eb.Or(eb.Shl(eb.ZExt(kl.carried[1], SsaType::I64()), eb.ConstI64(33)),
              eb.Shl(eb.ZExt(kl.carried[0], SsaType::I64()), eb.ConstI64(34))));
    const SsaValueId r = eb.CallInternal(
        key_fn_idx,
        std::array{src.row != kInvalidSsaValue ? src.row : src.desc, dst, phys,
                   packed},
        SsaType::I64());
    const SortKeyStepStateSsa n{
        eb.Trunc(r, SsaType::U8()),
        eb.Trunc(eb.LShr(r, eb.ConstI64(8)), SsaType::U8())};
    after_key(n);
    const auto out = eb.EndLoop(kl, std::array{n.state, n.row_tb});
    return {out[0], out[1]};
  };

  struct FenceSsa {
    SsaValueId key{kInvalidSsaValue};
    SsaValueId strict{kInvalidSsaValue};
    SsaValueId need_rest{kInvalidSsaValue};
  };
  auto fence_of = [&](LambSsaBuilder& eb, SsaValueId desc) {
    const SsaValueId flags =
        eb.DescLoad(desc, offsetof(Desc, flags), SsaType::I64());
    const SsaValueId c0 = eb.ConstI64(0);
    return FenceSsa{
        eb.DescLoad(desc, offsetof(Desc, fence_key), SsaType::Ptr()),
        eb.ICmp(SsaCmpPred::kNe, eb.And(flags, eb.ConstI64(1)), c0),
        eb.ICmp(SsaCmpPred::kNe, eb.And(flags, eb.ConstI64(2)), c0),
    };
  };

  // Helper 1 (fencing with >=2 keys): `tinylamb_sort_fence_row` -> `keep |
  // (tb<<1)`.
  uint32_t row_fn_idx = UINT32_MAX;
  if (fencing && keys.size() >= 2U) {
    LambSsaBuilder rb("tinylamb_sort_fence_row", SsaType::I64(),
                      "tinylamb.sort_fence_row");
    rb.Program().is_internal = true;
    rb.Program().no_inline = true;
    rb.Program().preserve_most = true;
    const SsaValueId p_desc = rb.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
        .nonnull = true,
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId p_dst = rb.AddParam(SsaParam{
        .name = "dst",
        .type = SsaType::Ptr(),
        .writeonly = true,
        .nocapture = true,
    });
    const SsaValueId p_phys =
        rb.AddParam(SsaParam{.name = "phys", .type = SsaType::I64()});
    const SsaValueId p_rnull =
        rb.AddParam(SsaParam{.name = "row_null", .type = SsaType::I64()});
    const SourceSsa src = columns_of(rb, p_desc);
    const FenceSsa fence = fence_of(rb, p_desc);
    const SsaValueId rnull_b =
        rb.ICmp(SsaCmpPred::kNe, p_rnull, rb.ConstI64(0));
    const SsaValueId c_zero = rb.ConstI64(0);
    const auto st = encode_row(
        rb, src, p_phys, rnull_b, p_dst, fence.key, rb.ConstU8(0),
        [&](const SortKeyStepStateSsa& s) {
          auto ih_gt = rb.BeginIf(
              "sf.gt", rb.ICmp(SsaCmpPred::kEq, s.state, rb.ConstU8(2)));
          rb.Return(c_zero);
          rb.EndIf(ih_gt);
          auto ih_acc = rb.BeginIf(
              "sf.ea", rb.And(rb.ICmp(SsaCmpPred::kEq, s.state, rb.ConstU8(1)),
                              rb.Not(fence.need_rest)));
          rb.Return(
              rb.Or(rb.ConstI64(1),
                    rb.Shl(rb.ZExt(s.row_tb, SsaType::I64()), rb.ConstI64(1))));
          rb.EndIf(ih_acc);
        });
    const SsaValueId before = rb.Select(
        fence.strict, rb.ICmp(SsaCmpPred::kEq, st.state, rb.ConstU8(1)),
        rb.ICmp(SsaCmpPred::kNe, st.state, rb.ConstU8(2)));
    const SsaValueId acc_val =
        rb.Or(rb.ConstI64(1),
              rb.Shl(rb.ZExt(st.row_tb, SsaType::I64()), rb.ConstI64(1)));
    rb.Return(rb.Select(before, acc_val, c_zero));
    row_fn_idx = b.AddHelper(std::move(rb).Finish());
  }

  // Main entry parameters.
  const SsaValueId count = b.AddParam(
      SsaParam{.name = "count", .type = SsaType::I64(), .no_undef = true});
  const SsaValueId in = b.AddParam(SsaParam{
      .name = from_rows ? "row_ptrs" : "desc",
      .type = SsaType::Ptr(),
      .align = from_rows ? 0U : static_cast<uint32_t>(alignof(void*)),
      .deref_bytes = from_rows ? 0U : static_cast<uint32_t>(sizeof(Desc)),
      .nonnull = !from_rows,
      .readonly = true,
      .nocapture = true,
  });
  const SsaValueId out2 = b.AddParam(SsaParam{
      .name = fencing ? "out_rows" : "out_keys",
      .type = SsaType::Ptr(),
      .noalias = true,
      .writeonly = true,
      .nocapture = true,
  });
  const SsaValueId out_tb = fencing ? b.AddParam(SsaParam{
                                          .name = "out_tb",
                                          .type = SsaType::Ptr(),
                                          .noalias = true,
                                          .writeonly = true,
                                          .nocapture = true,
                                      })
                                    : kInvalidSsaValue;

  const SsaValueId c_zero = b.ConstI64(0);
  const bool simd = simd_w >= 2U && keys.size() == 1U &&
                    layout.key_width == 8U && IsSimdFixed8SortKey(keys[0]);
  auto image_of = [&](SsaValueId raw) {
    const SsaValueId img = EmitSortable64Ssa(b, keys[0].kind, raw);
    return keys[0].ascending ? img : b.Not(img);
  };
  auto physical = [&](SsaValueId selection,
                      SsaValueId i) -> pair<SsaValueId, SsaValueId> {
    const SsaValueId has_sel = b.IsNotNullPtr(selection);
    auto ih = b.BeginIf("sk.sel", has_sel, std::array{SsaType::I64()});
    const SsaValueId sr =
        b.ZExt(b.LoadAt(selection, i, SsaType::U32(), 4), SsaType::I64());
    b.BeginElse(ih, std::array{sr});
    const SsaValueId phys = b.EndIf(ih, std::array{i})[0];
    return {phys,
            b.And(has_sel,
                  b.ICmp(SsaCmpPred::kEq, phys,
                         b.ConstI64(static_cast<int64_t>(kNullRowIndex))))};
  };
  auto dense_column = [&](SsaValueId desc) {
    return b.And(
        b.IsNullPtr(
            b.DescLoad(desc, offsetof(Desc, selection), SsaType::Ptr())),
        b.ICmp(SsaCmpPred::kEq,
               b.DescLoad(desc, offsetof(Desc, const_mask), SsaType::I64()),
               c_zero));
  };

  if (!fencing) {
    const SourceSsa cols = from_rows ? SourceSsa{} : columns_of(b, in);
    SsaValueId start = c_zero;
    if (simd) {
      const SsaValueId dense = from_rows ? b.ConstBool(true) : dense_column(in);
      auto ih_vec = b.BeginIf("sk.vec", dense, std::array{SsaType::I64()});
      const SsaValueId vec_end =
          b.And(count, b.ConstI64(~static_cast<int64_t>(simd_w - 1U)));
      auto vl = b.BeginLoop(SsaRegionKind::kLoopVec, "sn.simd", c_zero, vec_end,
                            {}, simd_w, 0, 0, true, true);
      SsaValueId raw = kInvalidSsaValue;
      if (from_rows) {
        const SsaValueId q =
            b.Add(vl.iv, b.ConstI64(static_cast<int64_t>(simd_w + 8U)));
        const SsaValueId pf_i =
            b.Select(b.ICmp(SsaCmpPred::kULt, q, count), q, vl.iv);
        b.Prefetch(b.LoadAt(in, pf_i, SsaType::Ptr(), 8), false, 1);
        const SsaValueId rows_v =
            b.LoadAt(in, vl.iv, SsaType::Ptr().WithLanes(simd_w), 8);
        auto ih_nr = b.BeginIf("snr.ok", b.ReduceOr(b.IsNullPtr(rows_v)), {},
                               SsaBranchHint::kUnlikely);
        b.Return(b.ConstI64(-1LL));
        b.EndIf(ih_nr);
        raw = b.ConstI64(0, simd_w);
        for (uint32_t lane = 0; lane < simd_w; ++lane) {
          const SsaValueId rp = b.ExtractLane(rows_v, lane, SsaType::Ptr());
          const SsaValueId cell =
              keys[0].row_byte_offset == 0
                  ? rp
                  : b.Gep(rp, b.ConstI64(keys[0].row_byte_offset), 1);
          raw = b.InsertLane(raw, b.Load(cell, SsaType::I64(), 1), lane);
        }
      } else {
        raw = b.LoadAt(cols.vals[0], vl.iv, SsaType::I64(simd_w), 8);
      }
      b.StoreAt(out2, vl.iv, EmitBigEndianSsa(b, image_of(raw)), 1);
      (void)b.EndLoop(vl, {});
      b.BeginElse(ih_vec, std::array{vec_end});
      start = b.EndIf(ih_vec, std::array{c_zero})[0];
    }

    auto sl = b.BeginLoop(SsaRegionKind::kLoopVec, "sn", start, count,
                          std::array{b.ConstU8(0)}, 1, 0, 0, true, true);
    SourceSsa src = cols;
    SsaValueId phys = sl.iv;
    SsaValueId row_null = b.ConstBool(false);
    if (from_rows) {
      src.row = b.LoadAt(in, sl.iv, SsaType::Ptr(), 8);
      auto ih_nr = b.BeginIf("snr.ok", b.IsNullPtr(src.row), {},
                             SsaBranchHint::kUnlikely);
      b.Return(b.ConstI64(-1LL));
      b.EndIf(ih_nr);
    } else {
      std::tie(phys, row_null) = physical(
          b.DescLoad(in, offsetof(Desc, selection), SsaType::Ptr()), sl.iv);
    }
    const SsaValueId dst = b.Gep(out2, sl.iv, layout.key_width);
    const auto st =
        encode_row(b, src, phys, row_null, dst, kInvalidSsaValue, sl.carried[0],
                   [](const SortKeyStepStateSsa&) {});
    const auto res = b.EndLoop(sl, std::array{st.row_tb});
    b.Return(b.ZExt(res[0], SsaType::I64()));
    return std::move(b).Finish();
  }

  // `kFenceCols`: Top-N fence filter over columnar sort keys.
  const SsaValueId selection =
      b.DescLoad(in, offsetof(Desc, selection), SsaType::Ptr());
  const SsaValueId out_keys =
      b.DescLoad(in, offsetof(Desc, out_keys), SsaType::Ptr());
  const SourceSsa cols =
      row_fn_idx == UINT32_MAX ? columns_of(b, in) : SourceSsa{};
  const FenceSsa fence =
      row_fn_idx == UINT32_MAX ? fence_of(b, in) : FenceSsa{};
  SsaValueId start = c_zero;
  SsaValueId n0 = c_zero;
  if (simd) {
    auto ih_vec = b.BeginIf("sk.vec", dense_column(in),
                            std::array{SsaType::I64(), SsaType::I64()});
    const SsaValueId vec_end =
        b.And(count, b.ConstI64(~static_cast<int64_t>(simd_w - 1U)));
    const SsaValueId bound = b.Splat(
        EmitBigEndianSsa(b, b.Load(fence.key, SsaType::I64(), 1)), simd_w);
    auto vl = b.BeginLoop(SsaRegionKind::kLoopVec, "sf.simd", c_zero, vec_end,
                          std::array{c_zero}, simd_w, 0, 0, true, true);
    const SsaValueId image =
        image_of(b.LoadAt(cols.vals[0], vl.iv, SsaType::I64(simd_w), 8));
    const SsaValueId keep =
        b.Select(fence.strict, b.ICmp(SsaCmpPred::kULt, image, bound),
                 b.ICmp(SsaCmpPred::kULe, image, bound));
    auto ih_wk = b.BeginIf("sf.wk", b.IsNotNullPtr(out_keys));
    (void)b.CompressStore(out_keys, vl.carried[0], EmitBigEndianSsa(b, image),
                          keep);
    b.EndIf(ih_wk);
    const SsaValueId next_n = b.CompressStore(
        out2, vl.carried[0], b.Iota(vl.iv, SsaType::U32(simd_w)), keep);
    const auto v_out = b.EndLoop(vl, std::array{next_n});
    b.BeginElse(ih_vec, std::array{vec_end, v_out[0]});
    const auto d_out = b.EndIf(ih_vec, std::array{c_zero, c_zero});
    start = d_out[0];
    n0 = d_out[1];
  }

  auto sl = b.BeginLoop(SsaRegionKind::kLoopVec, "sf", start, count,
                        std::array{n0, b.ConstU8(0)}, 1, 0, 0, true, true);
  const auto [phys, row_null] = physical(selection, sl.iv);
  const SsaValueId dst =
      b.Select(b.IsNullPtr(out_keys), b.ConstNullPtr(),
               b.Gep(out_keys, sl.carried[0], layout.key_width));
  SsaValueId keep = kInvalidSsaValue;
  SsaValueId tb = kInvalidSsaValue;
  if (row_fn_idx != UINT32_MAX) {
    const SsaValueId r = b.CallInternal(
        row_fn_idx, std::array{in, dst, phys, b.ZExt(row_null, SsaType::I64())},
        SsaType::I64());
    keep = b.Trunc(r, SsaType::Bool());
    tb = b.Trunc(b.LShr(r, b.ConstI64(1)), SsaType::U8());
  } else {
    const auto st = encode_row(b, cols, phys, row_null, dst, fence.key,
                               b.ConstU8(0), [](const SortKeyStepStateSsa&) {});
    keep =
        b.Select(fence.strict, b.ICmp(SsaCmpPred::kEq, st.state, b.ConstU8(1)),
                 b.ICmp(SsaCmpPred::kNe, st.state, b.ConstU8(2)));
    tb = b.Select(keep, st.row_tb, b.ConstU8(0));
  }
  auto ih_ap = b.BeginIf("sf.ap", keep, std::array{SsaType::I64()});
  b.StoreAt(out2, sl.carried[0], b.Trunc(sl.iv, SsaType::U32()), 4);
  b.BeginElse(ih_ap, std::array{b.Add(sl.carried[0], b.ConstI64(1),
                                      SsaCheckMode::kNuw)});
  const SsaValueId next_n = b.EndIf(ih_ap, std::array{sl.carried[0]})[0];
  const auto res = b.EndLoop(sl, std::array{next_n, b.Or(sl.carried[1], tb)});
  b.Store(out_tb, res[1], 1);
  b.Return(res[0]);
  return std::move(b).Finish();
}

}  // namespace

optional<JitInt64Kernels> JitInt64Kernels::LookupSortStage(
    span<const JitSortKeySpec> keys) {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return std::nullopt;
  }
  const auto tier = ResolveJitCompileTier(JitCompileTier::kTierA);
  const uint16_t prefer_w = PreferJitVectorWidth();
  auto impl =
      SortStageCacheInst().Lookup(BuildSortCacheKey(keys, tier, prefer_w));
  return Impl::Wrap(std::move(impl), /*cache_hit=*/true);
}

void* JitInt64Kernels::Impl::EnsureSortVariant(SortStageVariant v) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kSortVariantCount) return nullptr;
  static constexpr array<const char*, kSortVariantCount> kSyms{
      "tinylamb_sort_norm_cols", "tinylamb_sort_norm_rows",
      "tinylamb_sort_fence_cols", "tinylamb_sort_cmp_rows"};
  const char* sym = kSyms[vidx];
  const bool is_col_variant =
      v == SortStageVariant::kNormCols || v == SortStageVariant::kFenceCols;
  return EnsureCompiledSlot(
      sort_fns[vidx], sort_failed_epoch[vidx], sort_jits[vidx], sort_mu_,
      /*block_if_busy=*/true, /*check_budget_cancel=*/true,
      [&]() -> CompiledSlotResult<void*> {
        auto compile_sort = [&]() -> CompiledModPtr {
          InitializeLlvm();
          array<JitSortKeySpec, kMaxSortStageKeys> col_keys{};
          const JitSortKeySpec* key_ptr = sort_specs.data();
          if (is_col_variant) {
            for (size_t k = 0; k < sort_layout.key_count; ++k) {
              col_keys[k] = sort_specs[k];
              col_keys[k].null_bit_index = 0;
              col_keys[k].row_byte_offset = 0;
            }
            key_ptr = col_keys.data();
          }
          const auto feats = tier != JitCompileTier::kTierD
                                 ? TryGetHostTargetFeaturesLE()
                                 : std::nullopt;
          const uint8_t simd_w = static_cast<uint8_t>(
              feats ? SimdLaneWidth64(*feats, sort_prefer_w) : 1U);
          auto prog = BuildSortStageSsa({key_ptr, sort_layout.key_count},
                                        sort_layout, v, simd_w, sort_prefer_w);
          if (!prog) return nullptr;
          LambSsaOptOptions opt;
          opt.target_vec_lanes_64 = simd_w;
          return CompileLambSsaProgram(*prog, tier, "tinylamb_sort_stage", opt);
        };
        const bool use_col_cache =
            is_col_variant && !sort_col_cache_key.empty();
        bool col_hit = false;
        CompiledModPtr handle =
            use_col_cache ? SortColCacheInst().GetOrCompile(
                                string(1U, static_cast<char>('0' + vidx)) +
                                    sort_col_cache_key,
                                compile_sort, kChargedBytesOf, &col_hit)
                          : compile_sort();
        if (!handle) return {};
        void* fn = handle->Lookup<void*>(sym);
        if (fn == nullptr) return {nullptr, {}, 0, true};
        const size_t charged = use_col_cache ? 0 : handle->ChargedBytes();
        return {fn, std::move(handle), charged, false};
      },
      SortStageCacheInst(), sort_cache_key, this, &compile_ms);
}

optional<JitInt64Kernels> JitInt64Kernels::CompileSortStage(
    span<const JitSortKeySpec> keys) {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return std::nullopt;
  }
  const auto tier = ResolveJitCompileTier(JitCompileTier::kTierA);
  const uint16_t prefer_w = PreferJitVectorWidth();
  const string key = BuildSortCacheKey(keys, tier, prefer_w);
  bool cache_hit = false;
  auto impl = SortStageCacheInst().GetOrCompile(
      key,
      [&]() -> KernelImplPtr {
        StageProgram stage = StageProgram::Build(nullptr, {});
        if (stage.domains.empty() || stage.ops.empty()) return nullptr;
        const uint32_t cur_dom =
            static_cast<uint32_t>(stage.domains.size() - 1U);
        auto barrier = stage.ops.back();
        stage.ops.pop_back();
        barrier.aux =
            static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane);
        for (size_t k = 0; k < keys.size(); ++k) {
          stage.ops.push_back(StageProgram::Op{
              .kind = StageProgram::OpKind::kKeyNorm,
              .regime = ErrorRegime::kStrict,
              .domain_in = cur_dom,
              .domain_out = cur_dom,
              .scalar_id = static_cast<uint32_t>(k),
              .aux = static_cast<uint32_t>(keys[k].kind),
          });
        }
        stage.ops.push_back(StageProgram::Op{
            .kind = StageProgram::OpKind::kTopnFence,
            .regime = ErrorRegime::kStrict,
            .domain_in = cur_dom,
            .domain_out = cur_dom,
            .scalar_id = 0,
            .aux = static_cast<uint32_t>(keys.size()),
        });
        stage.ops.push_back(barrier);
        if (!stage.Valid()) {
          return nullptr;
        }
        auto out = std::make_shared<Impl>();
        out->sort_cache_key = key;
        out->sort_col_cache_key = BuildSortCacheKey(
            keys, tier, prefer_w, /*include_row_offsets=*/false);
        out->sort_prefer_w = prefer_w;
        out->sort_layout = layout;
        std::copy(keys.begin(), keys.end(), out->sort_specs.begin());
        out->tier = tier;
        return out;
      },
      [](const KernelImplPtr&) { return size_t{0}; }, &cache_hit);
  return Impl::Wrap(std::move(impl), cache_hit);
}
#endif

namespace {
bool ValidateSortColInputs(span<const JitSortKeySpec> keys,
                           const void* const* col_vals, uint32_t const_mask,
                           uint32_t const_null_mask) noexcept {
  if (col_vals == nullptr) return false;
  for (size_t k = 0; k < keys.size(); ++k) {
    const uint32_t bit = uint32_t{1} << k;
    const bool is_const_null =
        ((const_mask & bit) != 0U) && ((const_null_mask & bit) != 0U);
    if (keys[k].kind != JitSortKeyKind::kNull && !is_const_null &&
        col_vals[k] == nullptr) {
      return false;
    }
  }
  return true;
}
template <typename Fn, JitInt64Kernels::Impl::SortStageVariant kV>
Fn AcquireSortFn(JitInt64Kernels::Impl& impl, size_t rows) noexcept {
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw = impl.sort_fns[kIdx].load(kAcq);
#ifdef TINYLAMB_HAS_LLVM
  if (raw == nullptr) raw = impl.EnsureSortVariant(kV);
  if (raw != nullptr && impl.sort_jits[kIdx]) {
    impl.sort_jits[kIdx]->RecordExecution(rows);
  }
#else
  (void)rows;
#endif
  return reinterpret_cast<Fn>(raw);
}
void InitSortOutputs(uint8_t* out_tb, uint8_t* out_diff,
                     size_t key_width) noexcept {
  SetOpt(out_tb, uint8_t{0});
  if (out_diff != nullptr) std::memset(out_diff, 0, key_width);
}
void FinishSortEncode(uint64_t tb, uint8_t* out_keys, size_t count,
                      size_t key_width, uint8_t* out_tb,
                      uint8_t* out_diff) noexcept {
  SetOpt(out_tb, static_cast<uint8_t>(tb != 0ULL ? 1U : 0U));
  ComputeSortDiffMask(out_keys, count, key_width, out_diff);
}
}  // namespace

const SortKeyLayout& JitInt64Kernels::SortLayout() const noexcept {
  static const SortKeyLayout kEmpty{};
  return impl_ ? impl_->sort_layout : kEmpty;
}

bool JitInt64Kernels::EncodeSortKeysColumns(
    const SortColumnArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) return false;
  const SortKeyLayout& layout = impl_->sort_layout;
  InitSortOutputs(args.out_needs_tiebreak, args.out_diff_mask,
                  layout.key_width);
  if (args.count == 0) return true;
  if (args.out_keys == nullptr ||
      !ValidateSortColInputs({impl_->sort_specs.data(), layout.key_count},
                             args.col_vals, args.const_mask,
                             args.const_null_mask)) {
    return false;
  }
  auto fn =
      AcquireSortFn<Impl::SortNormColsFn, Impl::SortStageVariant::kNormCols>(
          *impl_, args.count);
  if (fn == nullptr) return false;
  const Impl::SortColDesc desc{args.col_vals, args.col_nulls, args.selection,
                               args.const_mask, args.const_null_mask};
  FinishSortEncode(CallJit(fn, U64(args.count), &desc, args.out_keys),
                   args.out_keys, args.count, layout.key_width,
                   args.out_needs_tiebreak, args.out_diff_mask);
  return true;
}

bool JitInt64Kernels::EncodeSortKeysRows(
    const SortRowArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) return false;
  const SortKeyLayout& layout = impl_->sort_layout;
  InitSortOutputs(args.out_needs_tiebreak, args.out_diff_mask,
                  layout.key_width);
  if (args.count == 0) return true;
  if (args.row_ptrs == nullptr || args.out_keys == nullptr) return false;
  auto fn =
      AcquireSortFn<Impl::SortNormRowsFn, Impl::SortStageVariant::kNormRows>(
          *impl_, args.count);
  if (fn == nullptr) return false;
  const uint64_t tb =
      CallJit(fn, U64(args.count), args.row_ptrs, args.out_keys);
  if (tb == UINT64_MAX) return false;
  FinishSortEncode(tb, args.out_keys, args.count, layout.key_width,
                   args.out_needs_tiebreak, args.out_diff_mask);
  return true;
}

size_t JitInt64Kernels::FilterTopNFenceColumns(
    const SortFenceArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) return SIZE_MAX;
  const SortKeyLayout& layout = impl_->sort_layout;
  SetOpt(args.out_needs_tiebreak, uint8_t{0});
  if (args.count == 0) return 0;
  if (args.fence_key == nullptr || args.out_rows == nullptr ||
      !ValidateSortColInputs({impl_->sort_specs.data(), layout.key_count},
                             args.col_vals, args.const_mask,
                             args.const_null_mask)) {
    return SIZE_MAX;
  }
  auto fn =
      AcquireSortFn<Impl::SortFenceColsFn, Impl::SortStageVariant::kFenceCols>(
          *impl_, args.count);
  if (fn == nullptr) return SIZE_MAX;
  const bool strict_less = args.allow_equal_skip && layout.all_fixed_width;
  const bool need_rest =
      args.out_keys != nullptr || args.out_needs_tiebreak != nullptr;
  const uint64_t flags = (strict_less ? uint64_t{1} : uint64_t{0}) |
                         (need_rest ? uint64_t{2} : uint64_t{0});
  const Impl::SortColDesc desc{
      args.col_vals,        args.col_nulls, args.selection, args.const_mask,
      args.const_null_mask, flags,          args.fence_key, args.out_keys};
  uint8_t tb = 0;
  const uint64_t out_n =
      CallJit(fn, U64(args.count), &desc, args.out_rows, &tb);
  SetOpt(args.out_needs_tiebreak, static_cast<uint8_t>(tb != 0U ? 1U : 0U));
  return static_cast<size_t>(out_n);
}

int32_t JitInt64Kernels::CompareSortRows(const uint8_t* lhs,
                                         const uint8_t* rhs) const noexcept {
  if (lhs == rhs) return 0;
  if (lhs == nullptr) return -1;
  if (rhs == nullptr) return 1;
  assert(impl_ && impl_->sort_layout.Valid());
  if (!impl_ || !impl_->sort_layout.Valid()) return 0;
  auto fn =
      AcquireSortFn<Impl::SortCmpRowsFn, Impl::SortStageVariant::kCmpRows>(
          *impl_, 1);
  if (fn == nullptr) {
    return CompareSortRowsTierC0(
        {impl_->sort_specs.data(), impl_->sort_layout.key_count}, lhs, rhs);
  }
  return CallJit(fn, lhs, rhs);
}

#ifdef TINYLAMB_HAS_LLVM
namespace {
// F5/K6/P2-3 window stage descriptors and process cache (Word64 bitmasks,
// zero-RMW sequential word stores, columnar fixed-ROWS input).
struct WinBoundaryDesc {
  const uint8_t* keys;
  const uint32_t* order;
  uint64_t n;
  uint64_t stride;
  uint64_t cmp_width;
  uint64_t* out_mask;
};
struct WinRankDesc {
  const uint32_t* order;
  const uint64_t* part_mask;
  const uint64_t* peer_mask;
  uint64_t lo;
  uint64_t hi;
  uint64_t mode_flags;
  int64_t* out_ints;
};
struct WinNavDesc {
  const uint8_t* const* row_ptrs;
  const uint32_t* order;
  uint64_t col_off;
  uint64_t null_bit_idx;
  uint64_t base;
  uint64_t part_end;
  uint64_t lo;
  uint64_t hi;
  uint64_t nav_offset;
  uint64_t flags;
  uint64_t default_bits;
  uint64_t* out_bits;
  uint64_t* out_nulls;
};
struct WinFixedRowsDesc {
  const uint64_t* vals;
  const uint64_t* nulls;
  const uint32_t* order_rows;  // order_p ? order_p + rel_lo : nullptr
  uint64_t* out_rows;          // order_p ? out_bits : out_bits + rel_lo
  uint64_t* out_nulls;
  WindowFixedRowsState* state;
  uint64_t m;
  uint64_t rows;
  int64_t lo_base;
  int64_t frame_span;
};
struct WinScanDesc {
  const uint64_t* vals;
  const uint64_t* nulls;
  const uint32_t* order_p;
  const uint64_t* peer_mask;
  WindowRingSlot* front;
  WindowRingSlot* back;
  uint64_t* out_bits;
  uint64_t* out_nulls;
  uint64_t peer_base;
  uint64_t m;
  uint64_t rel_lo;
  uint64_t rel_hi;
  int64_t start_delta;
  int64_t end_delta;
  uint64_t mode_flags;  // bits 0..1: frame, bits 2..3: subkind
};
constexpr const char* kWinBoundarySym = "tinylamb_win_boundary_mask";
constexpr const char* kWinRankSym = "tinylamb_win_rank";
constexpr const char* kWinNavSym = "tinylamb_win_nav";

// Internal per-frame lazy single-function slots (each stays 1 fn/module with
// low compile latency and minimal register pressure):
//   0..3: boundary, rank, nav, rows (COUNT without NULLs)
//   4..7: double_{rows_u, range_u, whole, bounded}
//   8..11: daba_{rows_u, range_u, whole, bounded}
//   12..16: rows_{count_null, sum, sum_null, avg, avg_null}
constexpr size_t kWinSlotCount = 17;
constexpr uint8_t WinRowsSlot(WindowFixedRowsKind kind,
                              bool has_nulls) noexcept {
  const unsigned variant =
      static_cast<unsigned>(kind) * 2U + (has_nulls ? 1U : 0U);
  return static_cast<uint8_t>(variant == 0U ? 3U : 11U + variant);
}
constexpr array<const char*, kWinSlotCount> kWinKernelSyms{
    kWinBoundarySym,
    kWinRankSym,
    kWinNavSym,
    "tinylamb_win_rows_count",
    "tinylamb_win_double_rows_u",
    "tinylamb_win_double_range_u",
    "tinylamb_win_double_whole",
    "tinylamb_win_double_bounded",
    "tinylamb_win_daba_rows_u",
    "tinylamb_win_daba_range_u",
    "tinylamb_win_daba_whole",
    "tinylamb_win_daba_bounded",
    "tinylamb_win_rows_count_null",
    "tinylamb_win_rows_sum",
    "tinylamb_win_rows_sum_null",
    "tinylamb_win_rows_avg",
    "tinylamb_win_rows_avg_null"};
constexpr array<const char*, kWinSlotCount> kWinKernelTags{
    "tinylamb_window_boundary",
    "tinylamb_window_rank",
    "tinylamb_window_nav",
    "tinylamb_window_rows_count",
    "tinylamb_window_double_rows_u",
    "tinylamb_window_double_range_u",
    "tinylamb_window_double_whole",
    "tinylamb_window_double_bounded",
    "tinylamb_window_daba_rows_u",
    "tinylamb_window_daba_range_u",
    "tinylamb_window_daba_whole",
    "tinylamb_window_daba_bounded",
    "tinylamb_window_rows_count_null",
    "tinylamb_window_rows_sum",
    "tinylamb_window_rows_sum_null",
    "tinylamb_window_rows_avg",
    "tinylamb_window_rows_avg_null"};

// ---------------------------------------------------------------------------
// Unified LambSSA Builder for All 17 Window Stage Kernels
// ---------------------------------------------------------------------------

optional<LambSsaProgram> BuildWindowKernelSsa(JitWindowStage::Kernel kernel,
                                              uint8_t frame_slot,
                                              uint8_t simd_w) {
  using enum JitWindowStage::Kernel;

  auto order_at = [](LambSsaBuilder& b, SsaValueId order, SsaValueId i) {
    return b.ZExt(b.LoadAt(order, i, SsaType::U32(), 4), SsaType::I64());
  };

  auto emit_clamp_i64 = [](LambSsaBuilder& b, SsaValueId x, SsaValueId hi) {
    const SsaValueId c0 = b.ConstI64(0);
    const SsaValueId non_neg = b.Select(b.ICmp(SsaCmpPred::kSLt, x, c0), c0, x);
    // Order `hi < non_neg ? hi : non_neg` -> `smin(hi, smax(x, 0))` to match
    // LLVM SCEV/IndVarSimplify canonical form and avoid duplicate clamps.
    return b.Select(b.ICmp(SsaCmpPred::kSLt, hi, non_neg), hi, non_neg);
  };

  // Flat single-level loop accumulating per-row `i1` bits in an SSA `i64`
  // word and flushing each 64-bit word (or final partial word, zero-padded)
  // once with zero read-modify-write. `get_out_mask` is evaluated inside the
  // 1-in-64 `kUnlikely` flush block so `out_nulls` never occupies a register
  // across the hot loop.
  auto emit_bitmask_loop_lazy =
      [](LambSsaBuilder& b, SsaValueId start, SsaValueId end,
         auto&& get_out_mask, SsaValueId out_word_base,
         span<const SsaValueId> inits, const string& tag, auto&& row_fn,
         bool inline_tail_flush = false) -> vector<SsaValueId> {
    const SsaValueId c0 = b.ConstI64(0);
    const SsaValueId c1 = b.ConstI64(1);
    const SsaValueId c63 = b.ConstI64(63);
    const SsaValueId c6 = b.ConstI64(6);
    const SsaValueId count = b.Sub(end, start);
    vector<SsaValueId> loop_inits;
    loop_inits.reserve(inits.size() + 1U);
    loop_inits.push_back(c0);
    loop_inits.insert(loop_inits.end(), inits.begin(), inits.end());
    auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, tag, c0, count, loop_inits,
                          1, 0, 0, true, true);
    vector<SsaValueId> cur_st(lh.carried.begin() + 1, lh.carried.end());
    auto [bit, nxt_st] =
        row_fn(b.Add(start, lh.iv, SsaCheckMode::kNuw), cur_st);
    const SsaValueId bpos = b.And(lh.iv, c63);
    const SsaValueId w1 =
        b.Or(lh.carried[0], b.Shl(b.ZExt(bit, SsaType::I64()), bpos));
    SsaValueId flush = b.ICmp(SsaCmpPred::kEq, bpos, c63);
    if (inline_tail_flush) {
      flush = b.Or(flush, b.ICmp(SsaCmpPred::kEq,
                                 b.Add(lh.iv, c1, SsaCheckMode::kNuw), count));
    }
    auto ih_fl = b.BeginIf(tag + ".fl", flush, {}, SsaBranchHint::kUnlikely);
    b.StoreAt(get_out_mask(),
              b.Add(out_word_base, b.LShr(lh.iv, c6), SsaCheckMode::kNuw), w1,
              8);
    b.EndIf(ih_fl);
    vector<SsaValueId> next_st;
    next_st.reserve(nxt_st.size() + 1U);
    next_st.push_back(b.Select(flush, c0, w1));
    next_st.insert(next_st.end(), nxt_st.begin(), nxt_st.end());
    const auto res = b.EndLoop(lh, next_st);
    if (!inline_tail_flush) {
      // Flush trailing partial word (< 64 rows) once after the loop so the hot
      // loop never checks `iv + 1 == count` twice.
      auto ih_tail = b.BeginIf(tag + ".flt",
                               b.ICmp(SsaCmpPred::kNe, b.And(count, c63), c0));
      b.StoreAt(get_out_mask(),
                b.Add(out_word_base, b.LShr(count, c6), SsaCheckMode::kNuw),
                res[0], 8);
      b.EndIf(ih_tail);
    }
    return vector<SsaValueId>(res.begin() + 1, res.end());
  };
  auto emit_bitmask_loop = [&](LambSsaBuilder& b, SsaValueId start,
                               SsaValueId end, SsaValueId out_mask,
                               SsaValueId out_word_base,
                               span<const SsaValueId> inits, const string& tag,
                               auto&& row_fn) -> vector<SsaValueId> {
    return emit_bitmask_loop_lazy(
        b, start, end, [&] { return out_mask; }, out_word_base, inits, tag,
        std::forward<decltype(row_fn)>(row_fn));
  };

  if (kernel == kBoundary) {
    using Desc = WinBoundaryDesc;
    LambSsaBuilder b(kWinBoundarySym, SsaType::Void(), "tinylamb.win_boundary");
    const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
    const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
    const uint8_t a_out = b.AddAliasDomain("out_mask", /*readonly=*/false);
    const SsaValueId darg = b.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(a_desc),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId keys =
        b.DescLoad(darg, offsetof(Desc, keys), SsaType::Ptr(a_in));
    const SsaValueId order =
        b.DescLoad(darg, offsetof(Desc, order), SsaType::Ptr(a_in));
    const SsaValueId n = b.DescLoad(darg, offsetof(Desc, n), SsaType::I64());
    const SsaValueId stride =
        b.DescLoad(darg, offsetof(Desc, stride), SsaType::I64());
    const SsaValueId width =
        b.DescLoad(darg, offsetof(Desc, cmp_width), SsaType::I64());
    const SsaValueId out_mask =
        b.DescLoad(darg, offsetof(Desc, out_mask), SsaType::Ptr(a_out));
    const SsaValueId c0 = b.ConstI64(0);
    const SsaValueId c1 = b.ConstI64(1);
    const SsaValueId unordered = b.IsNullPtr(order);

    auto ih_skip = b.BeginIf("win.skip", b.ICmp(SsaCmpPred::kEq, n, c0), {},
                             SsaBranchHint::kUnlikely);
    b.Return();
    b.EndIf(ih_skip);

    auto key_ptr = [&](SsaValueId i) {
      auto ih = b.BeginIf("wb.ord", unordered, std::array{SsaType::I64()});
      b.BeginElse(ih, std::array{i});
      const SsaValueId row = b.EndIf(ih, std::array{order_at(b, order, i)})[0];
      return b.Gep(keys, b.Mul(row, stride), 1);
    };

    auto scan = [&](const string& tag, auto&& key_of, auto&& differs) {
      const SsaValueId init_k = key_of(key_ptr(c0));
      (void)emit_bitmask_loop(
          b, c0, n, out_mask, c0, std::array{init_k}, tag,
          [&](SsaValueId i, const vector<SsaValueId>& prev)
              -> pair<SsaValueId, vector<SsaValueId>> {
            const SsaValueId q = b.Add(i, b.ConstI64(12));
            b.Prefetch(key_ptr(b.Select(b.ICmp(SsaCmpPred::kULt, q, n), q, i)),
                       false, 1);
            const SsaValueId cur = key_of(key_ptr(i));
            const SsaValueId bit =
                b.Or(b.ICmp(SsaCmpPred::kEq, i, c0), differs(prev[0], cur));
            return {bit, {cur}};
          });
      b.Return();
    };

    // cmp_width == 0
    auto ih_w0 = b.BeginIf("wb.cw0", b.ICmp(SsaCmpPred::kEq, width, c0));
    {
      b.StoreAt(out_mask, c0, c1, 8);
      const SsaValueId nwords = b.LShr(b.Add(n, b.ConstI64(63)), b.ConstI64(6));
      auto zl = b.BeginLoop(SsaRegionKind::kLoopVec, "wb.z", c1, nwords, {}, 1,
                            0, 0, true, false);
      b.StoreAt(out_mask, zl.iv, c0, 8);
      (void)b.EndLoop(zl, {});
      b.Return();
    }
    b.EndIf(ih_w0);

    // cmp_width == 8
    auto ih_w8 =
        b.BeginIf("wb.w8", b.ICmp(SsaCmpPred::kEq, width, b.ConstI64(8)));
    {
      if (simd_w >= 2U && (64U % simd_w) == 0U) {
        auto ih_dir = b.BeginIf(
            "wb.w8dir",
            b.And(unordered, b.ICmp(SsaCmpPred::kEq, stride, b.ConstI64(8))));
        {
          const SsaValueId c64 = b.ConstI64(64);
          const SsaValueId w0_end =
              b.Select(b.ICmp(SsaCmpPred::kULt, n, c64), n, c64);
          const SsaValueId k0 = b.LoadAt(keys, c0, SsaType::I64(), 8);
          (void)emit_bitmask_loop(
              b, c0, w0_end, out_mask, c0, std::array{k0}, "wb.dv0",
              [&](SsaValueId i, const vector<SsaValueId>& prev)
                  -> pair<SsaValueId, vector<SsaValueId>> {
                const SsaValueId cur = b.LoadAt(keys, i, SsaType::I64(), 8);
                return {b.Or(b.ICmp(SsaCmpPred::kEq, i, c0),
                             b.ICmp(SsaCmpPred::kNe, prev[0], cur)),
                        {cur}};
              });
          const SsaValueId full_end = b.And(n, b.ConstI64(~int64_t{63}));
          auto wl = b.BeginLoop(SsaRegionKind::kLoopWord64, "wb.dv8", c64,
                                full_end, {}, 1, 0, 0, true, true);
          SsaValueId word = c0;
          for (uint32_t k = 0; k < 64U; k += simd_w) {
            const SsaValueId pos =
                k == 0U ? wl.iv
                        : b.Add(wl.iv, b.ConstI64(k), SsaCheckMode::kNuw);
            const SsaValueId prev_v =
                b.LoadAt(keys, b.Sub(pos, c1), SsaType::I64(simd_w), 8);
            const SsaValueId cur_v =
                b.LoadAt(keys, pos, SsaType::I64(simd_w), 8);
            const SsaValueId cmp = b.ICmp(SsaCmpPred::kNe, prev_v, cur_v);
            const SsaValueId lbits = b.BitMask(cmp, SsaType::I64());
            word = k == 0U ? lbits : b.Or(word, b.Shl(lbits, b.ConstI64(k)));
          }
          b.StoreAt(out_mask, b.LShr(wl.iv, b.ConstI64(6)), word, 8);
          (void)b.EndLoop(wl, {});

          const SsaValueId tail_start =
              b.Select(b.ICmp(SsaCmpPred::kUGt, n, c64), full_end, n);
          auto ih_t =
              b.BeginIf("wb.dvt_go", b.ICmp(SsaCmpPred::kULt, tail_start, n));
          const SsaValueId tprev =
              b.LoadAt(keys, b.Sub(tail_start, c1), SsaType::I64(), 8);
          (void)emit_bitmask_loop(
              b, tail_start, n, out_mask, b.LShr(tail_start, b.ConstI64(6)),
              std::array{tprev}, "wb.dvt",
              [&](SsaValueId i, const vector<SsaValueId>& prev)
                  -> pair<SsaValueId, vector<SsaValueId>> {
                const SsaValueId cur = b.LoadAt(keys, i, SsaType::I64(), 8);
                return {b.ICmp(SsaCmpPred::kNe, prev[0], cur), {cur}};
              });
          b.EndIf(ih_t);
          b.Return();
        }
        b.EndIf(ih_dir);
      }
      scan(
          "wb.t8", [&](SsaValueId p) { return b.Load(p, SsaType::I64(), 1); },
          [&](SsaValueId av, SsaValueId bv) {
            return b.ICmp(SsaCmpPred::kNe, av, bv);
          });
    }
    b.EndIf(ih_w8);

    // cmp_width == 16
    auto ih_w16 =
        b.BeginIf("wb.w16", b.ICmp(SsaCmpPred::kEq, width, b.ConstI64(16)));
    {
      scan(
          "wb.l16", [&](SsaValueId p) { return b.Load(p, SsaType::U8(16), 1); },
          [&](SsaValueId av, SsaValueId bv) {
            return b.ReduceOr(b.ICmp(SsaCmpPred::kNe, av, bv));
          });
    }
    b.EndIf(ih_w16);

    // General cmp_width.
    scan(
        "wbg", [](SsaValueId p) { return p; },
        [&](SsaValueId pa, SsaValueId pb) {
          auto diff_u = [&](SsaType ty, SsaValueId off) {
            const SsaValueId va = b.Load(b.Gep(pa, off, 1), ty, 1);
            const SsaValueId vb = b.Load(b.Gep(pb, off, 1), ty, 1);
            const SsaValueId x = b.Xor(va, vb);
            return ty.ScalarBits() < 64U ? b.ZExt(x, SsaType::I64()) : x;
          };
          auto ih_lt8 =
              b.BeginIf("kn", b.ICmp(SsaCmpPred::kULt, width, b.ConstI64(8)),
                        std::array{SsaType::I64()});
          {
            auto bl = b.BeginLoop(SsaRegionKind::kLoopVec, "kn.b", c0, width,
                                  std::array{c0}, 1, 0, 0, true, true);
            const auto bo = b.EndLoop(
                bl,
                std::array{b.Or(bl.carried[0], diff_u(SsaType::U8(), bl.iv))});
            b.BeginElse(ih_lt8, std::array{bo[0]});
          }
          {
            const SsaValueId last = b.Sub(width, b.ConstI64(8));
            const SsaValueId init_d = diff_u(SsaType::I64(), last);
            auto wl = b.BeginWhile("kn.v", std::array{c0, init_d});
            b.BreakIf(b.ICmp(SsaCmpPred::kUGe, wl.carried[0], last),
                      std::array{wl.carried[0], wl.carried[1]});
            const SsaValueId nd =
                b.Or(wl.carried[1], diff_u(SsaType::I64(), wl.carried[0]));
            const auto vo = b.EndLoop(
                wl, std::array{
                        b.Add(wl.carried[0], b.ConstI64(8), SsaCheckMode::kNuw),
                        nd});
            const auto bits = b.EndIf(ih_lt8, std::array{vo[1]})[0];
            return b.ICmp(SsaCmpPred::kNe, bits, c0);
          }
        });
    b.Return();
    return std::move(b).Finish();
  }

  if (kernel == kRank) {
    using Desc = WinRankDesc;
    using State = WindowRankState;
    LambSsaBuilder b(kWinRankSym, SsaType::Void(), "tinylamb.win_rank");
    const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
    const uint8_t a_st = b.AddAliasDomain("state", /*readonly=*/false);
    const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
    const uint8_t a_out = b.AddAliasDomain("out_ints", /*readonly=*/false);
    const SsaValueId darg = b.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(a_desc),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId st = b.AddParam(SsaParam{
        .name = "state",
        .type = SsaType::Ptr(a_st),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(State)),
        .nonnull = true,
        .noalias = true,
        .nocapture = true,
    });
    const SsaValueId order =
        b.DescLoad(darg, offsetof(Desc, order), SsaType::Ptr(a_in));
    const SsaValueId part_mask =
        b.DescLoad(darg, offsetof(Desc, part_mask), SsaType::Ptr(a_in));
    const SsaValueId peer_mask =
        b.DescLoad(darg, offsetof(Desc, peer_mask), SsaType::Ptr(a_in));
    const SsaValueId lo = b.DescLoad(darg, offsetof(Desc, lo), SsaType::I64());
    const SsaValueId hi = b.DescLoad(darg, offsetof(Desc, hi), SsaType::I64());
    const SsaValueId flags =
        b.DescLoad(darg, offsetof(Desc, mode_flags), SsaType::I64());
    const SsaValueId out_ints =
        b.DescLoad(darg, offsetof(Desc, out_ints), SsaType::Ptr(a_out));
    const SsaValueId c0 = b.ConstI64(0);
    const SsaValueId c1 = b.ConstI64(1);
    const SsaValueId c2 = b.ConstI64(2);

    auto ih_skip = b.BeginIf("win.skip", b.ICmp(SsaCmpPred::kUGe, lo, hi), {},
                             SsaBranchHint::kUnlikely);
    b.Return();
    b.EndIf(ih_skip);

    const SsaValueId mode = b.And(flags, b.ConstI64(3));
    const SsaValueId whole =
        b.Load(b.Gep(st, b.ConstI64(offsetof(State, whole_val)), 1),
               SsaType::I64(), 8);
    const SsaValueId resumed =
        b.ICmp(SsaCmpPred::kNe, b.And(flags, b.ConstI64(256)), c0);
    const SsaValueId base0 = b.Load(
        b.Gep(st, b.ConstI64(offsetof(State, base)), 1), SsaType::I64(), 8);
    const SsaValueId head0 = b.Load(
        b.Gep(st, b.ConstI64(offsetof(State, head)), 1), SsaType::I64(), 8);
    const SsaValueId dense0 = b.Load(
        b.Gep(st, b.ConstI64(offsetof(State, dense)), 1), SsaType::I64(), 8);

    auto rl =
        b.BeginLoop(SsaRegionKind::kLoopVec, "wr", lo, hi,
                    std::array{base0, head0, dense0}, 1, 0, 0, true, false);
    const SsaValueId fresh =
        b.Not(b.And(resumed, b.ICmp(SsaCmpPred::kEq, rl.iv, lo)));
    const SsaValueId is_part =
        b.And(fresh, b.LoadBit(part_mask, rl.iv, 1, /*maybe_absent=*/true));
    const SsaValueId is_peer =
        b.And(fresh, b.LoadBit(peer_mask, rl.iv, 1, /*maybe_absent=*/true));
    const SsaValueId base = b.Select(is_part, rl.iv, rl.carried[0]);
    const SsaValueId head =
        b.Select(b.Or(is_part, is_peer), rl.iv, rl.carried[1]);
    const SsaValueId dense = b.Select(
        is_part, c1, b.Add(rl.carried[2], b.ZExt(is_peer, SsaType::I64())));
    const SsaValueId number = b.Add(b.Sub(rl.iv, base), c1);
    const SsaValueId rank = b.Add(b.Sub(head, base), c1);
    const SsaValueId value =
        b.Select(b.ICmp(SsaCmpPred::kULt, mode, c2),
                 b.Select(b.ICmp(SsaCmpPred::kEq, mode, c0), number, rank),
                 b.Select(b.ICmp(SsaCmpPred::kEq, mode, c2), dense, whole));
    b.StoreAt(out_ints, order_at(b, order, rl.iv), value, 8);
    const auto res = b.EndLoop(rl, std::array{base, head, dense});

    b.Store(b.Gep(st, b.ConstI64(offsetof(State, base)), 1), res[0], 8);
    b.Store(b.Gep(st, b.ConstI64(offsetof(State, head)), 1), res[1], 8);
    b.Store(b.Gep(st, b.ConstI64(offsetof(State, dense)), 1), res[2], 8);
    b.Return();
    return std::move(b).Finish();
  }

  if (kernel == kNav) {
    using Desc = WinNavDesc;
    LambSsaBuilder b(kWinNavSym, SsaType::Void(), "tinylamb.win_nav");
    const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
    const uint8_t a_rp = b.AddAliasDomain("row_ptrs", /*readonly=*/true);
    const uint8_t a_ord = b.AddAliasDomain("order", /*readonly=*/true);
    const uint8_t a_row = b.AddAliasDomain("row", /*readonly=*/true);
    const uint8_t a_ob = b.AddAliasDomain("out_bits", /*readonly=*/false);
    const uint8_t a_on = b.AddAliasDomain("out_nulls", /*readonly=*/false);
    const SsaValueId darg = b.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(a_desc),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });

    // Outlined `cold noinline preserve_most` helper filling default values and
    // default `out_nulls` words for the LAG prefix `[lo, lo + split_rel)` or
    // LEAD suffix `[lo + split_rel, hi)` with zero RMW. Returns the partial
    // boundary word for LAG (0 for LEAD). Passing `split_rel` keeps `lo`/`hi`/
    // `is_lag` dead across the hot loop in `tinylamb_win_nav`.
    LambSsaBuilder sb("wn.slow", SsaType::I64(), "tinylamb.win_nav.slow");
    sb.Program().is_internal = true;
    sb.Program().cold = true;
    sb.Program().preserve_most = true;
    const uint8_t sa_desc = sb.AddAliasDomain("desc", /*readonly=*/true);
    const uint8_t sa_ord = sb.AddAliasDomain("order", /*readonly=*/true);
    const uint8_t sa_ob = sb.AddAliasDomain("out_bits", /*readonly=*/false);
    const uint8_t sa_on = sb.AddAliasDomain("out_nulls", /*readonly=*/false);
    const SsaValueId sdarg = sb.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(sa_desc),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId ssplit =
        sb.AddParam(SsaParam{.name = "split_rel", .type = SsaType::I64()});
    const SsaValueId sword_in =
        sb.AddParam(SsaParam{.name = "word_in", .type = SsaType::I64()});
    {
      const SsaValueId sc0 = sb.ConstI64(0);
      const SsaValueId sc1 = sb.ConstI64(1);
      const SsaValueId sc6 = sb.ConstI64(6);
      const SsaValueId sc63 = sb.ConstI64(63);
      const SsaValueId s_flags =
          sb.DescLoad(sdarg, offsetof(Desc, flags), SsaType::I64());
      const SsaValueId s_is_lag =
          sb.ICmp(SsaCmpPred::kNe, sb.And(s_flags, sc1), sc0);
      const SsaValueId s_def_null =
          sb.ICmp(SsaCmpPred::kNe, sb.And(s_flags, sb.ConstI64(2)), sc0);
      const SsaValueId dv = sb.Select(
          s_def_null, sc0,
          sb.DescLoad(sdarg, offsetof(Desc, default_bits), SsaType::I64()));
      const SsaValueId d_lo =
          sb.DescLoad(sdarg, offsetof(Desc, lo), SsaType::I64());
      const SsaValueId d_hi =
          sb.DescLoad(sdarg, offsetof(Desc, hi), SsaType::I64());
      const SsaValueId mid = sb.Add(d_lo, ssplit);
      const SsaValueId slo = sb.Select(s_is_lag, d_lo, mid);
      const SsaValueId shi = sb.Select(s_is_lag, mid, d_hi);
      const SsaValueId s_ord =
          sb.DescLoad(sdarg, offsetof(Desc, order), SsaType::Ptr(sa_ord));
      const SsaValueId s_ob =
          sb.DescLoad(sdarg, offsetof(Desc, out_bits), SsaType::Ptr(sa_ob));
      auto dl = sb.BeginLoop(SsaRegionKind::kLoopVec, "wnsd", slo, shi, {}, 1,
                             0, 0, true, true);
      sb.StoreAt(s_ob, order_at(sb, s_ord, dl.iv), dv, 8);
      (void)sb.EndLoop(dl, {});

      const SsaValueId s_on =
          sb.DescLoad(sdarg, offsetof(Desc, out_nulls), SsaType::Ptr(sa_on));
      const SsaValueId def_word = sb.Select(s_def_null, sb.ConstI64(-1LL), sc0);
      auto ih_lag = sb.BeginIf("wns.lag", s_is_lag, std::array{SsaType::I64()});
      {
        const SsaValueId fw = sb.LShr(ssplit, sc6);
        const SsaValueId fb = sb.And(ssplit, sc63);
        auto wl = sb.BeginLoop(SsaRegionKind::kLoopVec, "wnsl", sc0, fw, {}, 1,
                               0, 0, true, false);
        sb.StoreAt(s_on, wl.iv, def_word, 8);
        (void)sb.EndLoop(wl, {});
        const SsaValueId ret_w =
            sb.Select(sb.And(s_def_null, sb.ICmp(SsaCmpPred::kNe, fb, sc0)),
                      sb.Sub(sb.Shl(sc1, fb), sc1), sc0);
        sb.BeginElse(ih_lag, std::array{ret_w});
      }
      {
        const SsaValueId count = sb.Sub(d_hi, d_lo);
        const SsaValueId nwords = sb.LShr(sb.Add(count, sc63), sc6);
        const SsaValueId rem = sb.And(count, sc63);
        const SsaValueId has_rem = sb.ICmp(SsaCmpPred::kNe, rem, sc0);
        const SsaValueId sw = sb.LShr(ssplit, sc6);
        const SsaValueId sb_pos = sb.And(ssplit, sc63);
        const SsaValueId has_part = sb.ICmp(SsaCmpPred::kNe, sb_pos, sc0);
        auto ih_p = sb.BeginIf("wns.p", has_part);
        {
          const SsaValueId avail = sb.Sub(sb.ConstI64(64), sb_pos);
          const SsaValueId dlen = sb.Sub(count, ssplit);
          const SsaValueId flen =
              sb.Select(sb.ICmp(SsaCmpPred::kULt, avail, dlen), avail, dlen);
          const SsaValueId fmask = sb.Select(
              s_def_null, sb.Shl(sb.Sub(sb.Shl(sc1, flen), sc1), sb_pos), sc0);
          sb.StoreAt(s_on, sw, sb.Or(sword_in, fmask), 8);
        }
        sb.EndIf(ih_p);
        const SsaValueId next_w = sb.Select(has_part, sb.Add(sw, sc1), sw);
        const SsaValueId tmask =
            sb.Select(s_def_null, sb.Sub(sb.Shl(sc1, rem), sc1), sc0);
        auto wl = sb.BeginLoop(SsaRegionKind::kLoopVec, "wnsr", next_w, nwords,
                               {}, 1, 0, 0, true, false);
        const SsaValueId is_last_part = sb.And(
            has_rem, sb.ICmp(SsaCmpPred::kEq, sb.Add(wl.iv, sc1), nwords));
        sb.StoreAt(s_on, wl.iv, sb.Select(is_last_part, tmask, def_word), 8);
        (void)sb.EndLoop(wl, {});
      }
      sb.Return(sb.EndIf(ih_lag, std::array{sc0})[0]);
    }
    const uint32_t slow_idx = b.AddHelper(std::move(sb).Finish());

    const SsaValueId lo = b.DescLoad(darg, offsetof(Desc, lo), SsaType::I64());
    const SsaValueId hi = b.DescLoad(darg, offsetof(Desc, hi), SsaType::I64());
    const SsaValueId c0 = b.ConstI64(0);
    const SsaValueId c6 = b.ConstI64(6);
    const SsaValueId c63 = b.ConstI64(63);

    auto ih_skip = b.BeginIf("win.skip", b.ICmp(SsaCmpPred::kUGe, lo, hi), {},
                             SsaBranchHint::kUnlikely);
    b.Return();
    b.EndIf(ih_skip);

    const SsaValueId flags =
        b.DescLoad(darg, offsetof(Desc, flags), SsaType::I64());
    const SsaValueId is_lag =
        b.ICmp(SsaCmpPred::kNe, b.And(flags, b.ConstI64(1)), c0);
    const SsaValueId dist =
        b.DescLoad(darg, offsetof(Desc, nav_offset), SsaType::I64());
    const SsaValueId base =
        b.DescLoad(darg, offsetof(Desc, base), SsaType::I64());
    const SsaValueId part_end =
        b.DescLoad(darg, offsetof(Desc, part_end), SsaType::I64());

    const SsaValueId cut_lag = b.Select(
        b.ICmp(SsaCmpPred::kULe, dist, b.Sub(hi, base)), b.Add(base, dist), hi);
    const SsaValueId cut_lead = b.Select(
        b.ICmp(SsaCmpPred::kULt, dist, part_end), b.Sub(part_end, dist), lo);
    const SsaValueId cut_raw = b.Select(is_lag, cut_lag, cut_lead);
    const SsaValueId cut0 =
        b.Select(b.ICmp(SsaCmpPred::kULt, cut_raw, lo), lo, cut_raw);
    const SsaValueId cut =
        b.Select(b.ICmp(SsaCmpPred::kUGt, cut0, hi), hi, cut0);
    const SsaValueId cut_rel = b.Sub(cut, lo);
    const SsaValueId count = b.Sub(hi, lo);

    auto ih_pre =
        b.BeginIf("wn.pre", b.And(is_lag, b.ICmp(SsaCmpPred::kNe, cut_rel, c0)),
                  std::array{SsaType::I64()}, SsaBranchHint::kUnlikely);
    b.BeginElse(ih_pre, std::array{b.CallInternal(
                            slow_idx, std::array{darg, cut_rel, c0})});
    const SsaValueId init_w = b.EndIf(ih_pre, std::array{c0})[0];

    const SsaValueId start_rel = b.Select(is_lag, cut_rel, c0);
    const SsaValueId end_rel = b.Select(is_lag, count, cut_rel);
    const SsaValueId out_nulls =
        b.DescLoad(darg, offsetof(Desc, out_nulls), SsaType::Ptr(a_on));
    const SsaValueId c1 = b.ConstI64(1);
    const SsaValueId init_on_p =
        b.Gep(out_nulls, b.LShr(start_rel, c6), sizeof(uint64_t));
    // Guard the hot loop on `start_rel < end_rel` so `dst_order` and
    // `src_order` are strictly inbounds `[base, part_end)` (never forming a
    // negative/poison `lo - dist` base GEP when `LAG` crosses `lo < dist`).
    auto ih_go =
        b.BeginIf("wn.go", b.ICmp(SsaCmpPred::kULt, start_rel, end_rel),
                  std::array{SsaType::I64(), SsaType::Ptr(a_on)});
    {
      const SsaValueId abs_start = b.Add(lo, start_rel);
      const SsaValueId src_start =
          b.Select(is_lag, b.Sub(abs_start, dist), b.Add(abs_start, dist));
      const SsaValueId order =
          b.DescLoad(darg, offsetof(Desc, order), SsaType::Ptr(a_ord));
      const SsaValueId dst_order = b.Gep(order, abs_start, sizeof(uint32_t));
      const SsaValueId src_order = b.Gep(order, src_start, sizeof(uint32_t));
      const SsaValueId out_bits =
          b.DescLoad(darg, offsetof(Desc, out_bits), SsaType::Ptr(a_ob));
      const SsaValueId row_ptrs =
          b.DescLoad(darg, offsetof(Desc, row_ptrs), SsaType::Ptr(a_rp));
      const SsaValueId nbit =
          b.DescLoad(darg, offsetof(Desc, null_bit_idx), SsaType::I64());
      const SsaValueId nbyte = b.LShr(nbit, b.ConstI64(3));
      const SsaValueId nmask =
          b.Trunc(b.Shl(c1, b.And(nbit, b.ConstI64(7))), SsaType::U8());
      const SsaValueId col_off =
          b.DescLoad(darg, offsetof(Desc, col_off), SsaType::I64());
      const SsaValueId init_bmask = b.Shl(c1, b.And(start_rel, c63));
      const SsaValueId loop_n = b.Sub(end_rel, start_rel);
      auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, "wn", c0, loop_n,
                            std::array{init_w, init_bmask, init_on_p}, 1, 0, 0,
                            true, true);
      const SsaValueId row = b.LoadAt(row_ptrs, order_at(b, src_order, lh.iv),
                                      SsaType::Ptr(a_row), 8);
      const SsaValueId nb = b.Load(b.Gep(row, nbyte, 1), SsaType::U8(), 1);
      const SsaValueId rn =
          b.ICmp(SsaCmpPred::kNe, b.And(nb, nmask), b.ConstU8(0));
      const SsaValueId rv =
          b.Select(rn, c0, b.Load(b.Gep(row, col_off, 1), SsaType::I64(), 1));
      b.StoreAt(out_bits, order_at(b, dst_order, lh.iv), rv, 8);
      const SsaValueId w1 =
          b.Select(rn, b.Or(lh.carried[0], lh.carried[1]), lh.carried[0]);
      const SsaValueId bm1 = b.Shl(lh.carried[1], c1);
      const SsaValueId flush = b.ICmp(SsaCmpPred::kEq, bm1, c0);
      auto ih_fl = b.BeginIf("wn.fl", flush, {}, SsaBranchHint::kUnlikely);
      b.Store(lh.carried[2], w1, 8);
      b.EndIf(ih_fl);
      const auto wn_out = b.EndLoop(
          lh, std::array{
                  b.Select(flush, c0, w1), b.Select(flush, c1, bm1),
                  b.Select(flush, b.Gep(lh.carried[2], c1, 8), lh.carried[2])});
      b.BeginElse(ih_go, std::array{wn_out[0], wn_out[2]});
    }
    const auto go_out = b.EndIf(ih_go, std::array{init_w, init_on_p});
    const SsaValueId final_w = go_out[0];
    const SsaValueId final_on_p = go_out[1];

    auto ih_post =
        b.BeginIf("wn.post", b.ICmp(SsaCmpPred::kULt, end_rel, count), {},
                  SsaBranchHint::kUnlikely);
    b.CallInternal(slow_idx, std::array{darg, end_rel, final_w});
    b.BeginElse(ih_post);
    auto ih_tail =
        b.BeginIf("wn.flt", b.ICmp(SsaCmpPred::kNe, b.And(count, c63), c0));
    b.Store(final_on_p, final_w, 8);
    b.EndIf(ih_tail);
    b.EndIf(ih_post);
    b.Return();
    return std::move(b).Finish();
  }

  if (kernel == kDoubleScan || kernel == kDabaExtremum) {
    using Desc = WinScanDesc;
    if (frame_slot >= 4U) return std::nullopt;
    const bool is_dbl_scan = kernel == kDoubleScan;
    const bool is_bounded = frame_slot == 3U;
    const bool is_range = frame_slot == 1U;
    const char* sym = kWinKernelSyms[(is_dbl_scan ? 4U : 8U) + frame_slot];

    LambSsaBuilder b(sym, SsaType::I64(),
                     is_dbl_scan ? "tinylamb.win_double" : "tinylamb.win_daba");
    const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
    const uint8_t a_st = b.AddAliasDomain("state", /*readonly=*/false);
    const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
    const uint8_t a_ob = b.AddAliasDomain("out_bits", /*readonly=*/false);
    const uint8_t a_on = b.AddAliasDomain("out_nulls", /*readonly=*/false);
    const uint8_t a_exact =
        is_dbl_scan ? b.AddAliasDomain("exact", /*readonly=*/false, true) : 0U;

    auto register_exact_specs = [&](LambSsaBuilder& eb, uint8_t exact_dom) {
      const uint32_t cold_add = eb.AddCallSpec(SsaExternalCallSpec{
          .name = "TinylambExactAddBits",
          .fallback_name = "",
          .ret_type = SsaType::I64(),
          .arg_types = {SsaType::Ptr(exact_dom), SsaType::I64(),
                        SsaType::I64()},
          .preserve_most = true,
          .readonly = false,
          .no_sync_no_free = false,
          .alias_group = exact_dom,
          .readonly_args = {},
          .nonnull_args = {},
      });
      const uint32_t round_sp = eb.AddCallSpec(SsaExternalCallSpec{
          .name = "TinylambExactRoundBits",
          .fallback_name = "",
          .ret_type = SsaType::I64(),
          .arg_types = {SsaType::Ptr(exact_dom)},
          .preserve_most = true,
          .readonly = true,
          .no_sync_no_free = false,
          .alias_group = exact_dom,
          .readonly_args = {0},
          .nonnull_args = {},
      });
      return std::pair{cold_add, round_sp};
    };

    // Builds the outlined `noinline` `preserve_most` peer-group scanner for
    // `frame_slot == 1` (`kRangeUnbounded`) returning `{packed_end_tag,
    // sum_bits}` where `tag = packed & 3` (`0`=oom, `1`=bail, `2`=null, `3`=ok)
    // and `peer_end = packed >> 2`. Isolating the peer scan loop from the outer
    // bitmask-and-scatter loop (and finalizing exact rounding / AVG in the
    // caller) keeps both functions lean on GPRs with full `deref_bytes`.
    uint32_t peer_helper_idx = UINT32_MAX;
    if (is_range) {
      LambSsaBuilder pb(
          is_dbl_scan ? "ws.dbl.peer" : "ws.daba.peer", SsaType::I64(),
          is_dbl_scan ? "tinylamb.win_double.peer" : "tinylamb.win_daba.peer");
      pb.Program().return_type2 = SsaType::I64();
      pb.Program().is_internal = true;
      pb.Program().no_inline = true;
      pb.Program().preserve_most = true;
      const uint8_t pa_desc = pb.AddAliasDomain("desc", true);
      const uint8_t pa_st = pb.AddAliasDomain("state", false);
      const uint8_t pa_in = pb.AddAliasDomain("in", true);
      const uint8_t pa_exact =
          is_dbl_scan ? pb.AddAliasDomain("exact", false, true) : 0U;

      uint32_t p_cold_add = 0, p_round = 0;
      if (is_dbl_scan) {
        std::tie(p_cold_add, p_round) = register_exact_specs(pb, pa_exact);
        (void)p_round;
      }

      const SsaValueId pdarg = pb.AddParam(SsaParam{
          .name = "desc",
          .type = SsaType::Ptr(pa_desc),
          .align = alignof(void*),
          .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
          .nonnull = true,
          .noalias = true,
          .readonly = true,
          .nocapture = true,
      });
      const SsaValueId pst = pb.AddParam(SsaParam{
          .name = "state",
          .type = SsaType::Ptr(pa_st),
          .align = alignof(void*),
          .deref_bytes =
              static_cast<uint32_t>(is_dbl_scan ? sizeof(WindowDoubleState)
                                                : sizeof(WindowDabaState)),
          .nonnull = true,
          .noalias = true,
          .nocapture = true,
      });
      const SsaValueId prel =
          pb.AddParam(SsaParam{.name = "rel", .type = SsaType::I64()});

      const SsaValueId pc0 = pb.ConstI64(0);
      const SsaValueId pc1 = pb.ConstI64(1);
      const SsaValueId pc2 = pb.ConstI64(2);
      const SsaValueId p_vals =
          pb.DescLoad(pdarg, offsetof(Desc, vals), SsaType::Ptr(pa_in));
      const SsaValueId p_nulls =
          pb.DescLoad(pdarg, offsetof(Desc, nulls), SsaType::Ptr(pa_in));
      const SsaValueId p_rhi =
          pb.DescLoad(pdarg, offsetof(Desc, rel_hi), SsaType::I64());
      const SsaValueId p_pm =
          pb.DescLoad(pdarg, offsetof(Desc, peer_mask), SsaType::Ptr(pa_in));
      const SsaValueId p_pbase =
          pb.DescLoad(pdarg, offsetof(Desc, peer_base), SsaType::I64());
      const SsaValueId p_mf =
          is_dbl_scan
              ? kInvalidSsaValue
              : pb.DescLoad(pdarg, offsetof(Desc, mode_flags), SsaType::I64());
      const SsaValueId p_sub = is_dbl_scan
                                   ? kInvalidSsaValue
                                   : pb.And(pb.LShr(p_mf, pc2), pb.ConstI64(3));
      const SsaValueId p_ext_dbl = is_dbl_scan
                                       ? pb.ConstBool(false)
                                       : pb.ICmp(SsaCmpPred::kUGe, p_sub, pc2);
      const SsaValueId p_ext_max =
          is_dbl_scan ? pb.ConstBool(false)
                      : pb.ICmp(SsaCmpPred::kNe, pb.And(p_sub, pc1), pc0);

      auto ld_pst = [&](uint32_t d_off, uint32_t e_off) {
        return pb.Load(pb.Gep(pst, pb.ConstI64(is_dbl_scan ? d_off : e_off), 1),
                       SsaType::I64(), 8);
      };
      auto st_pst = [&](SsaValueId v, uint32_t d_off, uint32_t e_off) {
        pb.Store(pb.Gep(pst, pb.ConstI64(is_dbl_scan ? d_off : e_off), 1), v,
                 8);
      };

      const SsaValueId p_dflags_in =
          is_dbl_scan ? ld_pst(offsetof(WindowDoubleState, flags), 0)
                      : kInvalidSsaValue;
      const SsaValueId p_allow_ts =
          is_dbl_scan ? pb.ICmp(SsaCmpPred::kNe, pb.And(p_dflags_in, pc1), pc0)
                      : pb.ConstBool(false);
      const SsaValueId p_init_ex =
          is_dbl_scan ? pb.ICmp(SsaCmpPred::kNe, pb.And(p_dflags_in, pc2), pc0)
                      : pb.ConstBool(false);
      const SsaValueId p_init_av = ld_pst(offsetof(WindowDoubleState, sum_bits),
                                          offsetof(WindowDabaState, ext_bits));
      const SsaValueId p_init_ac = ld_pst(offsetof(WindowDoubleState, cnt),
                                          offsetof(WindowDabaState, has_val));
      const SsaValueId p_has_pm = pb.IsNotNullPtr(p_pm);
      auto p_ld_exact = [&] {
        return pb.Load(
            pb.Gep(pst, pb.ConstI64(offsetof(WindowDoubleState, exact_sum)), 1),
            SsaType::Ptr(pa_exact), 8);
      };
      auto p_call_exact = [&](SsaValueId bits) {
        const SsaValueId ok =
            pb.CallCold(p_cold_add, std::array{p_ld_exact(), bits, pc1});
        auto ih = pb.BeginIf("ws.poom", pb.ICmp(SsaCmpPred::kEq, ok, pc0), {},
                             SsaBranchHint::kUnlikely);
        pb.Return2(pc0, pc0);
        pb.EndIf(ih);
      };

      auto pw = pb.BeginWhile(
          "ws.ph", std::array{prel, p_init_av, p_init_ac, p_init_ex});
      const SsaValueId valid =
          pb.Not(pb.LoadBit(p_nulls, pw.carried[0], 1, /*maybe_absent=*/true));
      auto ih_lv = pb.BeginIf("ws.lv", valid, std::array{SsaType::I64()});
      const SsaValueId raw =
          pb.LoadAt(p_vals, pw.carried[0], SsaType::I64(), 8);
      if (!is_dbl_scan) {
        auto ih_nan = pb.BeginIf(
            "ws.ok",
            pb.And(p_ext_dbl, pb.IsNaN(pb.BitCast(raw, SsaType::F64()))), {},
            SsaBranchHint::kUnlikely);
        pb.Return2(pc1, pc0);
        pb.EndIf(ih_nan);
      }
      pb.BeginElse(ih_lv, std::array{raw});
      const SsaValueId ev = pb.EndIf(ih_lv, std::array{pc0})[0];

      SsaValueId nav = pw.carried[1];
      SsaValueId nac = pw.carried[2];
      SsaValueId nex = pw.carried[3];
      if (!is_dbl_scan) {
        auto ih_v = pb.BeginIf("ws.v", valid,
                               std::array{SsaType::I64(), SsaType::I64()},
                               SsaBranchHint::kLikely);
        auto ih_ed =
            pb.BeginIf("ws.ed", p_ext_dbl, std::array{SsaType::Bool()});
        const SsaValueId cf = pb.BitCast(ev, SsaType::F64());
        const SsaValueId rf = pb.BitCast(nav, SsaType::F64());
        const SsaValueId fb =
            pb.Select(p_ext_max, pb.FCmp(SsaCmpPred::kOGt, cf, rf),
                      pb.FCmp(SsaCmpPred::kOLt, cf, rf));
        pb.BeginElse(ih_ed, std::array{fb});
        const SsaValueId ib =
            pb.Select(p_ext_max, pb.ICmp(SsaCmpPred::kSGt, ev, nav),
                      pb.ICmp(SsaCmpPred::kSLt, ev, nav));
        const SsaValueId bet = pb.EndIf(ih_ed, std::array{ib})[0];
        const SsaValueId take = pb.Or(pb.ICmp(SsaCmpPred::kEq, nac, pc0), bet);
        pb.BeginElse(ih_v, std::array{pb.Select(take, ev, nav), pc1});
        const auto vo = pb.EndIf(ih_v, std::array{nav, nac});
        nav = vo[0];
        nac = vo[1];
      } else {
        auto ih_v = pb.BeginIf(
            "ws.v", valid,
            std::array{SsaType::I64(), SsaType::I64(), SsaType::Bool()},
            SsaBranchHint::kLikely);
        const SsaValueId ac1 = pb.Add(nac, pc1);
        const SsaValueId is_first = pb.ICmp(SsaCmpPred::kEq, nac, pc0);
        // Compute TwoSum only when not yet promoted; route both `nex == true`
        // and TwoSum failure through a single `p_call_exact(ev)` site so clang
        // only saves call-argument registers once in the loop.
        auto ih_ex = pb.BeginIf(
            "ws.ex", nex,
            std::array{SsaType::I64(), SsaType::Bool(), SsaType::Bool()},
            SsaBranchHint::kUnlikely);
        pb.BeginElse(ih_ex,
                     std::array{nav, pb.ConstBool(true), pb.ConstBool(false)});
        const SsaValueId ts = pb.TwoSumAdd(pb.BitCast(nav, SsaType::F64()),
                                           pb.BitCast(ev, SsaType::F64()));
        const SsaValueId ts_ok = pb.RegionResult(ts, 1, SsaType::Bool());
        const SsaValueId nb = pb.Select(is_first, ev, ts);
        const SsaValueId ok =
            pb.And(p_allow_ts, pb.Select(is_first, pb.IsFinite(ev), ts_ok));
        const auto ex_out =
            pb.EndIf(ih_ex, std::array{nb, pb.Not(ok), pb.Not(is_first)});
        auto ih_cold =
            pb.BeginIf("ws.ec", ex_out[1], std::array{SsaType::I64()},
                       SsaBranchHint::kUnlikely);
        auto ih_sd = pb.BeginIf("ws.sd", ex_out[2]);
        p_call_exact(nav);
        pb.EndIf(ih_sd);
        p_call_exact(ev);
        pb.BeginElse(ih_cold, std::array{pc0});
        const SsaValueId res_av = pb.EndIf(ih_cold, std::array{ex_out[0]})[0];
        pb.BeginElse(ih_v, std::array{res_av, ac1, ex_out[1]});
        const auto v_out = pb.EndIf(ih_v, std::array{nav, nac, nex});
        nav = v_out[0];
        nac = v_out[1];
        nex = v_out[2];
      }

      const SsaValueId pi1 = pb.Add(pw.carried[0], pc1);
      pb.BreakIf(pb.ICmp(SsaCmpPred::kUGe, pi1, p_rhi),
                 std::array{pi1, nav, nac, nex});
      auto ih_pm = pb.BeginIf("ws.pm", p_has_pm, std::array{SsaType::Bool()});
      const SsaValueId pm_b = pb.LoadBit(p_pm, pb.Add(p_pbase, pi1), 1, false);
      pb.BeginElse(ih_pm, std::array{pm_b});
      const SsaValueId is_start =
          pb.EndIf(ih_pm, std::array{pb.ConstBool(false)})[0];
      pb.BreakIf(is_start, std::array{pi1, nav, nac, nex});
      const auto p_out = pb.EndLoop(pw, std::array{pi1, nav, nac, nex});

      st_pst(p_out[0], offsetof(WindowDoubleState, win_hi),
             offsetof(WindowDabaState, win_hi));
      st_pst(p_out[2], offsetof(WindowDoubleState, cnt),
             offsetof(WindowDabaState, has_val));
      st_pst(p_out[1], offsetof(WindowDoubleState, sum_bits),
             offsetof(WindowDabaState, ext_bits));
      if (is_dbl_scan) {
        const SsaValueId p_dflags_out =
            ld_pst(offsetof(WindowDoubleState, flags), 0);
        const SsaValueId nf =
            pb.Or(pb.And(p_dflags_out, pb.ConstI64(~int64_t{2})),
                  pb.Select(p_out[3], pc2, pc0));
        st_pst(nf, offsetof(WindowDoubleState, flags), 0);
      }

      const SsaValueId nl = pb.ICmp(SsaCmpPred::kEq, p_out[2], pc0);
      const SsaValueId tag = pb.Select(nl, pc2, pb.ConstI64(3));
      pb.Return2(pb.Or(pb.Shl(p_out[0], pc2), tag),
                 pb.Select(nl, pc0, p_out[1]));
      peer_helper_idx = b.AddHelper(std::move(pb).Finish());
    }

    // Builds the outlined `noinline` `preserve_most` DABA step helper for
    // `frame_slot == 3` (`kRowsBounded`) returning `{abits, atag}` (`0`=bail,
    // `1`=null, `2`=ok) so outer loop registers never spill across `ws.push` /
    // `ws.pop`.
    uint32_t step_helper_idx = UINT32_MAX;
    if (is_bounded) {
      LambSsaBuilder sb(
          is_dbl_scan ? "ws.dbl.step" : "ws.daba.step", SsaType::I64(),
          is_dbl_scan ? "tinylamb.win_double.step" : "tinylamb.win_daba.step");
      sb.Program().return_type2 = SsaType::I64();
      sb.Program().is_internal = true;
      sb.Program().no_inline = true;
      sb.Program().preserve_most = true;
      const uint8_t sa_desc = sb.AddAliasDomain("desc", true);
      const uint8_t sa_st = sb.AddAliasDomain("state", false);
      const uint8_t sa_in = sb.AddAliasDomain("in", true);
      const uint8_t sa_front = sb.AddAliasDomain("front", false);
      const uint8_t sa_back = sb.AddAliasDomain("back", false);

      const SsaValueId sdarg = sb.AddParam(SsaParam{
          .name = "desc",
          .type = SsaType::Ptr(sa_desc),
          .readonly = true,
          .nocapture = true,
      });
      const SsaValueId sst = sb.AddParam(SsaParam{
          .name = "state",
          .type = SsaType::Ptr(sa_st),
          .noalias = true,
          .nocapture = true,
      });
      const SsaValueId swlo =
          sb.AddParam(SsaParam{.name = "wlo", .type = SsaType::I64()});
      const SsaValueId swhi =
          sb.AddParam(SsaParam{.name = "whi", .type = SsaType::I64()});

      const SsaValueId sc0 = sb.ConstI64(0);
      const SsaValueId sc1 = sb.ConstI64(1);
      const SsaValueId sc2 = sb.ConstI64(2);
      auto ld_sst = [&](uint32_t d_off, uint32_t e_off) {
        return sb.Load(sb.Gep(sst, sb.ConstI64(is_dbl_scan ? d_off : e_off), 1),
                       SsaType::I64(), 8);
      };
      auto st_sst = [&](SsaValueId v, uint32_t d_off, uint32_t e_off) {
        sb.Store(sb.Gep(sst, sb.ConstI64(is_dbl_scan ? d_off : e_off), 1), v,
                 8);
      };
      auto require_s = [&](SsaValueId ok) {
        auto ih =
            sb.BeginIf("ws.sbail", sb.Not(ok), {}, SsaBranchHint::kUnlikely);
        sb.Return2(sc0, sc0);
        sb.EndIf(ih);
      };
      auto load_slot = [&](SsaValueId arr,
                           SsaValueId idx) -> pair<SsaValueId, SsaValueId> {
        const SsaValueId sp = sb.Gep(arr, idx, sizeof(WindowRingSlot));
        const SsaValueId v = sb.Load(sp, SsaType::I64(), 8);
        const SsaValueId c =
            sb.Load(sb.Gep(sp, sb.ConstI64(8), 1), SsaType::I64(), 8);
        return {v, c};
      };
      auto store_slot = [&](SsaValueId arr, SsaValueId idx, SsaValueId v,
                            SsaValueId c) {
        const SsaValueId sp = sb.Gep(arr, idx, sizeof(WindowRingSlot));
        sb.Store(sp, v, 8);
        sb.Store(sb.Gep(sp, sb.ConstI64(8), 1), c, 8);
      };

      const SsaValueId prev_hi = ld_sst(offsetof(WindowDoubleState, win_hi),
                                        offsetof(WindowDabaState, win_hi));
      auto ih_jmp =
          sb.BeginIf("ws.jmp", sb.ICmp(SsaCmpPred::kULt, prev_hi, swlo));
      st_sst(swlo, offsetof(WindowDoubleState, win_lo),
             offsetof(WindowDabaState, win_lo));
      st_sst(swlo, offsetof(WindowDoubleState, win_hi),
             offsetof(WindowDabaState, win_hi));
      st_sst(sc0, offsetof(WindowDoubleState, front_len),
             offsetof(WindowDabaState, front_len));
      st_sst(sc0, offsetof(WindowDoubleState, back_len),
             offsetof(WindowDabaState, back_len));
      st_sst(sc0, offsetof(WindowDoubleState, back_sum_bits),
             offsetof(WindowDabaState, back_bits));
      st_sst(sc0, offsetof(WindowDoubleState, back_cnt),
             offsetof(WindowDabaState, has_back));
      sb.EndIf(ih_jmp);

      const SsaValueId hi0 = ld_sst(offsetof(WindowDoubleState, win_hi),
                                    offsetof(WindowDabaState, win_hi));
      const SsaValueId bl0 = ld_sst(offsetof(WindowDoubleState, back_len),
                                    offsetof(WindowDabaState, back_len));
      const SsaValueId bv0 = ld_sst(offsetof(WindowDoubleState, back_sum_bits),
                                    offsetof(WindowDabaState, back_bits));
      const SsaValueId bc0 = ld_sst(offsetof(WindowDoubleState, back_cnt),
                                    offsetof(WindowDabaState, has_back));

      const SsaValueId s_vals =
          sb.DescLoad(sdarg, offsetof(Desc, vals), SsaType::Ptr(sa_in));
      const SsaValueId s_nulls =
          sb.DescLoad(sdarg, offsetof(Desc, nulls), SsaType::Ptr(sa_in));
      const SsaValueId push_back =
          sb.DescLoad(sdarg, offsetof(Desc, back), SsaType::Ptr(sa_back));
      const SsaValueId subk =
          is_dbl_scan
              ? kInvalidSsaValue
              : sb.And(sb.LShr(sb.DescLoad(sdarg, offsetof(Desc, mode_flags),
                                           SsaType::I64()),
                               sc2),
                       sb.ConstI64(3));
      const SsaValueId ext_dbl =
          is_dbl_scan ? kInvalidSsaValue : sb.ICmp(SsaCmpPred::kUGe, subk, sc2);
      const SsaValueId ext_max =
          is_dbl_scan ? kInvalidSsaValue
                      : sb.ICmp(SsaCmpPred::kNe, sb.And(subk, sc1), sc0);

      auto ext_better = [&](SsaValueId cand, SsaValueId cur) {
        const SsaValueId ib =
            sb.Select(ext_max, sb.ICmp(SsaCmpPred::kSGt, cand, cur),
                      sb.ICmp(SsaCmpPred::kSLt, cand, cur));
        const SsaValueId cf = sb.BitCast(cand, SsaType::F64());
        const SsaValueId rf = sb.BitCast(cur, SsaType::F64());
        const SsaValueId fb =
            sb.Select(ext_max, sb.FCmp(SsaCmpPred::kOGt, cf, rf),
                      sb.FCmp(SsaCmpPred::kOLt, cf, rf));
        return sb.Select(ext_dbl, fb, ib);
      };
      auto get_allow_ts = [&]() {
        return sb.ICmp(
            SsaCmpPred::kNe,
            sb.And(ld_sst(offsetof(WindowDoubleState, flags), 0), sc1), sc0);
      };
      auto merge_lr = [&](SsaValueId av, SsaValueId ac, SsaValueId bv,
                          SsaValueId bc) -> pair<SsaValueId, SsaValueId> {
        const SsaValueId a_emp = sb.ICmp(SsaCmpPred::kEq, ac, sc0);
        const SsaValueId b_emp = sb.ICmp(SsaCmpPred::kEq, bc, sc0);
        if (!is_dbl_scan) {
          const SsaValueId take_b =
              sb.Or(a_emp, sb.And(sb.Not(b_emp), ext_better(bv, av)));
          return {sb.Select(take_b, bv, av), sb.Or(ac, bc)};
        }
        const SsaValueId one_v = sb.Select(a_emp, bv, av);
        const SsaValueId one_c = sb.Select(a_emp, bc, ac);
        auto ih = sb.BeginIf("ws.mb", sb.Or(a_emp, b_emp),
                             std::array{SsaType::I64(), SsaType::I64()});
        sb.BeginElse(ih, std::array{one_v, one_c});
        const SsaValueId ts = sb.TwoSumAdd(sb.BitCast(av, SsaType::F64()),
                                           sb.BitCast(bv, SsaType::F64()));
        const SsaValueId ok = sb.RegionResult(ts, 1, SsaType::Bool());
        require_s(sb.And(get_allow_ts(), ok));
        const auto m_out = sb.EndIf(ih, std::array{ts, sb.Add(ac, bc)});
        return {m_out[0], m_out[1]};
      };

      // `ws.push`: `[hi0, swhi)`
      auto pl = sb.BeginLoop(SsaRegionKind::kLoopVec, "ws.push", hi0, swhi,
                             std::array{bl0, bv0, bc0}, 1, 0, 0, true, true);
      const SsaValueId valid =
          sb.Not(sb.LoadBit(s_nulls, pl.iv, 1, /*maybe_absent=*/true));
      auto ih_lv = sb.BeginIf("ws.lv", valid, std::array{SsaType::I64()});
      const SsaValueId raw = sb.LoadAt(s_vals, pl.iv, SsaType::I64(), 8);
      if (!is_dbl_scan) {
        const SsaValueId is_nan =
            sb.And(ext_dbl, sb.IsNaN(sb.BitCast(raw, SsaType::F64())));
        require_s(sb.Not(is_nan));
      } else {
        require_s(sb.And(get_allow_ts(), sb.IsFinite(raw)));
      }
      sb.BeginElse(ih_lv, std::array{raw});
      const SsaValueId ev = sb.EndIf(ih_lv, std::array{sc0})[0];
      const SsaValueId ec = sb.ZExt(valid, SsaType::I64());
      store_slot(push_back, pl.carried[0], ev, ec);
      const auto [nbv, nbc] = merge_lr(pl.carried[1], pl.carried[2], ev, ec);
      const auto pushed =
          sb.EndLoop(pl, std::array{sb.Add(pl.carried[0], sc1), nbv, nbc});
      st_sst(swhi, offsetof(WindowDoubleState, win_hi),
             offsetof(WindowDabaState, win_hi));

      // `ws.pop`: `[lo0, swlo)`
      const SsaValueId lo0 = ld_sst(offsetof(WindowDoubleState, win_lo),
                                    offsetof(WindowDabaState, win_lo));
      const SsaValueId fl0 = ld_sst(offsetof(WindowDoubleState, front_len),
                                    offsetof(WindowDabaState, front_len));
      const SsaValueId pop_back =
          sb.DescLoad(sdarg, offsetof(Desc, back), SsaType::Ptr(sa_back));
      const SsaValueId b_front =
          sb.DescLoad(sdarg, offsetof(Desc, front), SsaType::Ptr(sa_front));
      auto popl = sb.BeginLoop(SsaRegionKind::kLoopVec, "ws.pop", lo0, swlo,
                               std::array{fl0, pushed[0], pushed[1], pushed[2]},
                               1, 0, 0, true, true);
      auto ih_flp =
          sb.BeginIf("ws.flp", sb.ICmp(SsaCmpPred::kEq, popl.carried[0], sc0),
                     std::array{SsaType::I64(), SsaType::I64(), SsaType::I64(),
                                SsaType::I64()});
      {
        auto flw = sb.BeginWhile("ws.fh", std::array{sc0, popl.carried[1]});
        sb.BreakIf(sb.ICmp(SsaCmpPred::kEq, flw.carried[1], sc0),
                   std::array{flw.carried[0], flw.carried[1]});
        const SsaValueId fbl1 = sb.Sub(flw.carried[1], sc1);
        const auto [cv, cc] = load_slot(pop_back, fbl1);
        auto ih_fm =
            sb.BeginIf("ws.fmg", sb.ICmp(SsaCmpPred::kNe, flw.carried[0], sc0),
                       std::array{SsaType::I64(), SsaType::I64()});
        const auto [fv, fc] = load_slot(b_front, sb.Sub(flw.carried[0], sc1));
        const auto [mv, mc] = merge_lr(cv, cc, fv, fc);
        sb.BeginElse(ih_fm, std::array{mv, mc});
        const auto sv_sc = sb.EndIf(ih_fm, std::array{cv, cc});
        store_slot(b_front, flw.carried[0], sv_sc[0], sv_sc[1]);
        const auto f_out =
            sb.EndLoop(flw, std::array{sb.Add(flw.carried[0], sc1), fbl1});
        sb.BeginElse(ih_flp, std::array{f_out[0], sc0, sc0, sc0});
      }
      const auto aft_flp =
          sb.EndIf(ih_flp, std::array{popl.carried[0], popl.carried[1],
                                      popl.carried[2], popl.carried[3]});
      const auto popped =
          sb.EndLoop(popl, std::array{sb.Sub(aft_flp[0], sc1), aft_flp[1],
                                      aft_flp[2], aft_flp[3]});

      st_sst(swlo, offsetof(WindowDoubleState, win_lo),
             offsetof(WindowDabaState, win_lo));
      st_sst(popped[0], offsetof(WindowDoubleState, front_len),
             offsetof(WindowDabaState, front_len));
      st_sst(popped[1], offsetof(WindowDoubleState, back_len),
             offsetof(WindowDabaState, back_len));
      st_sst(popped[2], offsetof(WindowDoubleState, back_sum_bits),
             offsetof(WindowDabaState, back_bits));
      st_sst(popped[3], offsetof(WindowDoubleState, back_cnt),
             offsetof(WindowDabaState, has_back));

      auto ih_qf = sb.BeginIf("ws.qf", sb.ICmp(SsaCmpPred::kNe, popped[0], sc0),
                              std::array{SsaType::I64(), SsaType::I64()});
      const auto [fv, fc] = load_slot(b_front, sb.Sub(popped[0], sc1));
      const auto [mv, mc] = merge_lr(fv, fc, popped[2], popped[3]);
      sb.BeginElse(ih_qf, std::array{mv, mc});
      const auto q_out = sb.EndIf(ih_qf, std::array{popped[2], popped[3]});

      const SsaValueId q_null = sb.ICmp(SsaCmpPred::kEq, q_out[1], sc0);
      SsaValueId abits = sc0;
      if (!is_dbl_scan) {
        abits = sb.Select(q_null, sc0, q_out[0]);
      } else {
        auto ih_fn = sb.BeginIf("ws.fn", q_null, std::array{SsaType::I64()});
        sb.BeginElse(ih_fn, std::array{sc0});
        const SsaValueId is_avg_s = sb.ICmp(
            SsaCmpPred::kNe,
            sb.And(sb.LShr(sb.DescLoad(sdarg, offsetof(Desc, mode_flags),
                                       SsaType::I64()),
                           sc2),
                   sb.ConstI64(3)),
            sc0);
        auto ih_fa = sb.BeginIf("ws.fa", is_avg_s, std::array{SsaType::I64()});
        const SsaValueId avg_b =
            sb.BitCast(sb.FDiv(sb.BitCast(q_out[0], SsaType::F64()),
                               sb.UIToFP(q_out[1], SsaType::F64())),
                       SsaType::I64());
        sb.BeginElse(ih_fa, std::array{avg_b});
        const auto fa_out = sb.EndIf(ih_fa, std::array{q_out[0]});
        abits = sb.EndIf(ih_fn, std::array{fa_out[0]})[0];
      }
      sb.Return2(abits, sb.Select(q_null, sc1, sc2));
      step_helper_idx = b.AddHelper(std::move(sb).Finish());
    }

    const SsaValueId darg = b.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(a_desc),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId st = b.AddParam(SsaParam{
        .name = "state",
        .type = SsaType::Ptr(a_st),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(
            is_dbl_scan ? sizeof(WindowDoubleState) : sizeof(WindowDabaState)),
        .nonnull = true,
        .noalias = true,
        .nocapture = true,
    });

    uint32_t cold_add_sp = 0, round_sp = 0;
    if (is_dbl_scan && !is_bounded && frame_slot != 0U) {
      std::tie(cold_add_sp, round_sp) = register_exact_specs(b, a_exact);
    }

    const SsaValueId c0 = b.ConstI64(0);
    const SsaValueId c1 = b.ConstI64(1);
    const SsaValueId c2 = b.ConstI64(2);
    auto ld_out_nulls = [&] {
      return b.DescLoad(darg, offsetof(Desc, out_nulls), SsaType::Ptr(a_on));
    };
    const SsaValueId rel_lo =
        b.DescLoad(darg, offsetof(Desc, rel_lo), SsaType::I64());
    const SsaValueId rel_hi =
        b.DescLoad(darg, offsetof(Desc, rel_hi), SsaType::I64());

    if (is_range) {
      // Frame 1: kRangeUnbounded — outer bitmask/scatter loop calling the
      // outlined `preserve_most` peer-group scanner once per peer group.
      const SsaValueId r_mf =
          is_dbl_scan
              ? b.DescLoad(darg, offsetof(Desc, mode_flags), SsaType::I64())
              : kInvalidSsaValue;
      const SsaValueId r_is_avg =
          is_dbl_scan ? b.ICmp(SsaCmpPred::kNe,
                               b.And(b.LShr(r_mf, c2), b.ConstI64(3)), c0)
                      : b.ConstBool(false);
      (void)emit_bitmask_loop_lazy(
          b, rel_lo, rel_hi, ld_out_nulls, c0,
          std::array{rel_lo, c0, b.ConstBool(true)}, "ws.rg",
          [&](SsaValueId rel, const vector<SsaValueId>& s)
              -> pair<SsaValueId, vector<SsaValueId>> {
            auto ih_p = b.BeginIf(
                "ws.pg", b.ICmp(SsaCmpPred::kEq, rel, s[0]),
                std::array{SsaType::I64(), SsaType::I64(), SsaType::Bool()});
            const SsaValueId packed =
                b.CallInternal(peer_helper_idx, std::array{darg, st, rel});
            SsaValueId fbits = b.RegionResult(packed, 1, SsaType::I64());
            const SsaValueId tag = b.And(packed, b.ConstI64(3));
            auto ih_err =
                b.BeginIf("ws.perr", b.ICmp(SsaCmpPred::kULt, tag, c2), {},
                          SsaBranchHint::kUnlikely);
            b.Return(b.Select(b.ICmp(SsaCmpPred::kEq, tag, c0),
                              b.ConstI64(-1LL), c0));
            b.EndIf(ih_err);
            const SsaValueId pend = b.LShr(packed, c2);
            const SsaValueId fnl = b.ICmp(SsaCmpPred::kEq, tag, c2);
            if (is_dbl_scan) {
              auto ih_fn = b.BeginIf("ws.fn", fnl, std::array{SsaType::I64()});
              b.BeginElse(ih_fn, std::array{c0});
              const SsaValueId st_fl = b.Load(
                  b.Gep(st, b.ConstI64(offsetof(WindowDoubleState, flags)), 1),
                  SsaType::I64(), 8);
              const SsaValueId is_ex =
                  b.ICmp(SsaCmpPred::kNe, b.And(st_fl, c2), c0);
              auto ih_fr = b.BeginIf("ws.fr", is_ex, std::array{SsaType::I64()},
                                     SsaBranchHint::kUnlikely);
              const SsaValueId ex_ptr = b.Load(
                  b.Gep(st, b.ConstI64(offsetof(WindowDoubleState, exact_sum)),
                        1),
                  SsaType::Ptr(a_exact), 8);
              const SsaValueId rb = b.CallCold(round_sp, std::array{ex_ptr});
              b.BeginElse(ih_fr, std::array{rb});
              const SsaValueId sb = b.EndIf(ih_fr, std::array{fbits})[0];
              auto ih_fa =
                  b.BeginIf("ws.fa", r_is_avg, std::array{SsaType::I64()});
              const SsaValueId st_cnt = b.Load(
                  b.Gep(st, b.ConstI64(offsetof(WindowDoubleState, cnt)), 1),
                  SsaType::I64(), 8);
              const SsaValueId avg_b =
                  b.BitCast(b.FDiv(b.BitCast(sb, SsaType::F64()),
                                   b.UIToFP(st_cnt, SsaType::F64())),
                            SsaType::I64());
              b.BeginElse(ih_fa, std::array{avg_b});
              const SsaValueId res_b = b.EndIf(ih_fa, std::array{sb})[0];
              fbits = b.EndIf(ih_fn, std::array{res_b})[0];
            }
            b.BeginElse(ih_p, std::array{pend, fbits, fnl});
            const auto j = b.EndIf(ih_p, std::array{s[0], s[1], s[2]});
            const SsaValueId op =
                b.DescLoad(darg, offsetof(Desc, order_p), SsaType::Ptr(a_in));
            auto ih_o = b.BeginIf("ws.o", b.IsNotNullPtr(op),
                                  std::array{SsaType::I64()});
            b.BeginElse(ih_o, std::array{order_at(b, op, rel)});
            const SsaValueId dst = b.EndIf(ih_o, std::array{rel})[0];
            b.StoreAt(
                b.DescLoad(darg, offsetof(Desc, out_bits), SsaType::Ptr(a_ob)),
                dst, j[1], 8);
            return {j[2], {j[0], j[1], j[2]}};
          });
      b.Return(c1);
      return std::move(b).Finish();
    }

    if (is_bounded) {
      (void)emit_bitmask_loop_lazy(
          b, rel_lo, rel_hi, ld_out_nulls, c0, {}, "ws.rb",
          [&](SsaValueId rel, const vector<SsaValueId>&)
              -> pair<SsaValueId, vector<SsaValueId>> {
            const SsaValueId sd =
                b.DescLoad(darg, offsetof(Desc, start_delta), SsaType::I64());
            const SsaValueId ed =
                b.DescLoad(darg, offsetof(Desc, end_delta), SsaType::I64());
            const SsaValueId m_val =
                b.DescLoad(darg, offsetof(Desc, m), SsaType::I64());
            const SsaValueId wlo = emit_clamp_i64(b, b.Add(rel, sd), m_val);
            const SsaValueId whi =
                emit_clamp_i64(b, b.Add(b.Add(rel, ed), c1), m_val);
            auto ih = b.BeginIf("ws.da", b.ICmp(SsaCmpPred::kULt, wlo, whi),
                                std::array{SsaType::I64(), SsaType::Bool()});
            const SsaValueId c_res =
                b.CallInternal(step_helper_idx, std::array{darg, st, wlo, whi});
            const SsaValueId atag = b.RegionResult(c_res, 1, SsaType::I64());
            auto ih_b = b.BeginIf("ws.ok", b.ICmp(SsaCmpPred::kEq, atag, c0),
                                  {}, SsaBranchHint::kUnlikely);
            b.Return(c0);
            b.EndIf(ih_b);
            b.BeginElse(ih,
                        std::array{c_res, b.ICmp(SsaCmpPred::kEq, atag, c1)});
            const auto out = b.EndIf(ih, std::array{c0, b.ConstBool(true)});
            const SsaValueId op =
                b.DescLoad(darg, offsetof(Desc, order_p), SsaType::Ptr(a_in));
            auto ih_o = b.BeginIf("ws.o", b.IsNotNullPtr(op),
                                  std::array{SsaType::I64()});
            b.BeginElse(ih_o, std::array{order_at(b, op, rel)});
            const SsaValueId dst = b.EndIf(ih_o, std::array{rel})[0];
            b.StoreAt(
                b.DescLoad(darg, offsetof(Desc, out_bits), SsaType::Ptr(a_ob)),
                dst, out[0], 8);
            return {out[1], {}};
          });
      b.Return(c1);
      return std::move(b).Finish();
    }

    // Frames 0 (`kRowsUnbounded`), 1 (`kRangeUnbounded`), 2
    // (`kWholePartition`). Load only hot loop pointers up front; reload cold
    // descriptor/state fields on demand so `darg` stays in 1 register with
    // minimal %rsp spills.
    const SsaValueId vals =
        b.DescLoad(darg, offsetof(Desc, vals), SsaType::Ptr(a_in));
    const SsaValueId nulls =
        b.DescLoad(darg, offsetof(Desc, nulls), SsaType::Ptr(a_in));
    const SsaValueId mf =
        b.DescLoad(darg, offsetof(Desc, mode_flags), SsaType::I64());
    const SsaValueId subkind = b.And(b.LShr(mf, c2), b.ConstI64(3));

    const SsaValueId is_avg =
        is_dbl_scan ? b.ICmp(SsaCmpPred::kNe, subkind, c0) : b.ConstBool(false);
    const SsaValueId ext_dbl = is_dbl_scan
                                   ? b.ConstBool(false)
                                   : b.ICmp(SsaCmpPred::kUGe, subkind, c2);
    const SsaValueId ext_max =
        is_dbl_scan ? b.ConstBool(false)
                    : b.ICmp(SsaCmpPred::kNe, b.And(subkind, c1), c0);

    auto ld_st = [&](uint32_t d_off, uint32_t e_off) {
      return b.Load(b.Gep(st, b.ConstI64(is_dbl_scan ? d_off : e_off), 1),
                    SsaType::I64(), 8);
    };
    auto st_st = [&](SsaValueId v, uint32_t d_off, uint32_t e_off) {
      b.Store(b.Gep(st, b.ConstI64(is_dbl_scan ? d_off : e_off), 1), v, 8);
    };

    const SsaValueId dflags = is_dbl_scan
                                  ? ld_st(offsetof(WindowDoubleState, flags), 0)
                                  : kInvalidSsaValue;
    const SsaValueId allow_ts =
        is_dbl_scan ? b.ICmp(SsaCmpPred::kNe, b.And(dflags, c1), c0)
                    : b.ConstBool(false);
    const SsaValueId init_exact =
        is_dbl_scan ? b.ICmp(SsaCmpPred::kNe, b.And(dflags, c2), c0)
                    : b.ConstBool(false);
    auto ld_exact_ptr = [&] {
      return b.Load(
          b.Gep(st, b.ConstI64(offsetof(WindowDoubleState, exact_sum)), 1),
          SsaType::Ptr(a_exact), 8);
    };
    const SsaValueId init_a_val = ld_st(offsetof(WindowDoubleState, sum_bits),
                                        offsetof(WindowDabaState, ext_bits));
    const SsaValueId init_a_cnt = ld_st(offsetof(WindowDoubleState, cnt),
                                        offsetof(WindowDabaState, has_val));

    auto store_out_val = [&](SsaValueId rel, SsaValueId val) {
      const SsaValueId op =
          b.DescLoad(darg, offsetof(Desc, order_p), SsaType::Ptr(a_in));
      auto ih =
          b.BeginIf("ws.o", b.IsNotNullPtr(op), std::array{SsaType::I64()});
      b.BeginElse(ih, std::array{order_at(b, op, rel)});
      const SsaValueId dst = b.EndIf(ih, std::array{rel})[0];
      b.StoreAt(b.DescLoad(darg, offsetof(Desc, out_bits), SsaType::Ptr(a_ob)),
                dst, val, 8);
    };
    auto read_elem = [&](SsaValueId idx) -> pair<SsaValueId, SsaValueId> {
      const SsaValueId valid =
          b.Not(b.LoadBit(nulls, idx, 1, /*maybe_absent=*/true));
      auto ih = b.BeginIf("ws.lv", valid, std::array{SsaType::I64()});
      const SsaValueId raw = b.LoadAt(vals, idx, SsaType::I64(), 8);
      if (!is_dbl_scan) {
        auto ih_nan = b.BeginIf(
            "ws.ok", b.And(ext_dbl, b.IsNaN(b.BitCast(raw, SsaType::F64()))),
            {}, SsaBranchHint::kUnlikely);
        b.Return(c0);
        b.EndIf(ih_nan);
      }
      b.BeginElse(ih, std::array{raw});
      const SsaValueId v = b.EndIf(ih, std::array{c0})[0];
      return {v, b.ZExt(valid, SsaType::I64())};
    };
    auto ext_better = [&](SsaValueId cand, SsaValueId cur) {
      auto ih_ed = b.BeginIf("ws.ed", ext_dbl, std::array{SsaType::Bool()});
      const SsaValueId cf = b.BitCast(cand, SsaType::F64());
      const SsaValueId rf = b.BitCast(cur, SsaType::F64());
      const SsaValueId fb = b.Select(ext_max, b.FCmp(SsaCmpPred::kOGt, cf, rf),
                                     b.FCmp(SsaCmpPred::kOLt, cf, rf));
      b.BeginElse(ih_ed, std::array{fb});
      const SsaValueId ib =
          b.Select(ext_max, b.ICmp(SsaCmpPred::kSGt, cand, cur),
                   b.ICmp(SsaCmpPred::kSLt, cand, cur));
      return b.EndIf(ih_ed, std::array{ib})[0];
    };
    auto call_exact_cold = [&](SsaValueId bits) {
      const SsaValueId ok =
          b.CallCold(cold_add_sp, std::array{ld_exact_ptr(), bits, c1});
      auto ih = b.BeginIf("ws.oom", b.ICmp(SsaCmpPred::kEq, ok, c0), {},
                          SsaBranchHint::kUnlikely);
      b.Return(b.ConstI64(-1LL));
      b.EndIf(ih);
    };
    auto absorb_prefix = [&](SsaValueId av, SsaValueId ac, SsaValueId ex,
                             SsaValueId ev,
                             SsaValueId ec) -> array<SsaValueId, 3> {
      const SsaValueId valid = b.ICmp(SsaCmpPred::kNe, ec, c0);
      if (!is_dbl_scan) {
        auto ih_v =
            b.BeginIf("ws.v", valid, std::array{SsaType::I64(), SsaType::I64()},
                      SsaBranchHint::kLikely);
        const SsaValueId take =
            b.Or(b.ICmp(SsaCmpPred::kEq, ac, c0), ext_better(ev, av));
        b.BeginElse(ih_v, std::array{b.Select(take, ev, av), c1});
        const auto vo = b.EndIf(ih_v, std::array{av, ac});
        return {vo[0], vo[1], ex};
      }
      auto ih_v =
          b.BeginIf("ws.v", valid,
                    std::array{SsaType::I64(), SsaType::I64(), SsaType::Bool()},
                    SsaBranchHint::kLikely);
      const SsaValueId ac1 = b.Add(ac, c1);
      const SsaValueId is_first = b.ICmp(SsaCmpPred::kEq, ac, c0);
      auto ih_ex = b.BeginIf(
          "ws.ex", ex,
          std::array{SsaType::I64(), SsaType::Bool(), SsaType::Bool()},
          SsaBranchHint::kUnlikely);
      b.BeginElse(ih_ex, std::array{av, b.ConstBool(true), b.ConstBool(false)});
      const SsaValueId ts = b.TwoSumAdd(b.BitCast(av, SsaType::F64()),
                                        b.BitCast(ev, SsaType::F64()));
      const SsaValueId ts_ok = b.RegionResult(ts, 1, SsaType::Bool());
      const SsaValueId nb = b.Select(is_first, ev, ts);
      const SsaValueId ok =
          b.And(allow_ts, b.Select(is_first, b.IsFinite(ev), ts_ok));
      const auto ex_out =
          b.EndIf(ih_ex, std::array{nb, b.Not(ok), b.Not(is_first)});
      auto ih_cold = b.BeginIf("ws.ec", ex_out[1], std::array{SsaType::I64()},
                               SsaBranchHint::kUnlikely);
      // Single cold `preserve_most` call site keeps TwoSum hot loop spill-free.
      auto ih_sd = b.BeginIf("ws.sd", ex_out[2]);
      call_exact_cold(av);
      b.EndIf(ih_sd);
      call_exact_cold(ev);
      b.BeginElse(ih_cold, std::array{c0});
      const SsaValueId res_av = b.EndIf(ih_cold, std::array{ex_out[0]})[0];
      b.BeginElse(ih_v, std::array{res_av, ac1, ex_out[1]});
      const auto v_out = b.EndIf(ih_v, std::array{av, ac, ex});
      return {v_out[0], v_out[1], v_out[2]};
    };

    auto finalize_val = [&](SsaValueId av, SsaValueId ac,
                            SsaValueId ex) -> pair<SsaValueId, SsaValueId> {
      const SsaValueId nl = b.ICmp(SsaCmpPred::kEq, ac, c0);
      if (!is_dbl_scan) return {b.Select(nl, c0, av), nl};
      auto ih_fn = b.BeginIf("ws.fn", nl, std::array{SsaType::I64()});
      b.BeginElse(ih_fn, std::array{c0});
      auto ih_fr = b.BeginIf("ws.fr", ex, std::array{SsaType::I64()},
                             SsaBranchHint::kUnlikely);
      const SsaValueId rb = b.CallCold(round_sp, std::array{ld_exact_ptr()});
      b.BeginElse(ih_fr, std::array{rb});
      const SsaValueId sb = b.EndIf(ih_fr, std::array{av})[0];
      auto ih_fa = b.BeginIf("ws.fa", is_avg, std::array{SsaType::I64()});
      const SsaValueId avg_b = b.BitCast(
          b.FDiv(b.BitCast(sb, SsaType::F64()), b.UIToFP(ac, SsaType::F64())),
          SsaType::I64());
      b.BeginElse(ih_fa, std::array{avg_b});
      const SsaValueId res_b = b.EndIf(ih_fa, std::array{sb})[0];
      const SsaValueId bits = b.EndIf(ih_fn, std::array{res_b})[0];
      return {bits, nl};
    };

    auto store_state = [&](SsaValueId whi, SsaValueId av, SsaValueId ac,
                           SsaValueId ex) {
      st_st(whi, offsetof(WindowDoubleState, win_hi),
            offsetof(WindowDabaState, win_hi));
      st_st(ac, offsetof(WindowDoubleState, cnt),
            offsetof(WindowDabaState, has_val));
      st_st(av, offsetof(WindowDoubleState, sum_bits),
            offsetof(WindowDabaState, ext_bits));
      if (is_dbl_scan) {
        const SsaValueId nf =
            b.Or(b.And(dflags, b.ConstI64(~int64_t{2})), b.Select(ex, c2, c0));
        st_st(nf, offsetof(WindowDoubleState, flags), 0);
      }
    };

    if (frame_slot == 0U && is_dbl_scan) {
      // Frame 0 (`kRowsUnbounded`, DOUBLE): keep the hot TwoSum loop completely
      // call-free and outline ExactF64Sum continuation into a `cold noinline
      // preserve_most` helper so both functions stay lean on GPRs with full
      // `deref_bytes`.
      LambSsaBuilder xb("ws.dbl.exact_tail", SsaType::I64(),
                        "tinylamb.win_double.exact");
      xb.Program().is_internal = true;
      xb.Program().cold = true;
      xb.Program().preserve_most = true;
      const uint8_t xa_desc = xb.AddAliasDomain("desc", true);
      const uint8_t xa_st = xb.AddAliasDomain("state", false);
      const uint8_t xa_in = xb.AddAliasDomain("in", true);
      const uint8_t xa_ob = xb.AddAliasDomain("out_bits", false);
      const uint8_t xa_on = xb.AddAliasDomain("out_nulls", false);
      const uint8_t xa_exact = xb.AddAliasDomain("exact", false, true);
      const auto [x_add_sp, x_round_sp] = register_exact_specs(xb, xa_exact);
      const SsaValueId xdarg = xb.AddParam(SsaParam{
          .name = "desc",
          .type = SsaType::Ptr(xa_desc),
          .align = alignof(void*),
          .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
          .nonnull = true,
          .noalias = true,
          .readonly = true,
          .nocapture = true,
      });
      const SsaValueId xst = xb.AddParam(SsaParam{
          .name = "state",
          .type = SsaType::Ptr(xa_st),
          .align = alignof(void*),
          .deref_bytes = static_cast<uint32_t>(sizeof(WindowDoubleState)),
          .nonnull = true,
          .noalias = true,
          .nocapture = true,
      });
      const SsaValueId x_start =
          xb.AddParam(SsaParam{.name = "start_rel", .type = SsaType::I64()});
      const SsaValueId x_word0 =
          xb.AddParam(SsaParam{.name = "init_word", .type = SsaType::I64()});
      {
        const SsaValueId xc0 = xb.ConstI64(0);
        const SsaValueId xc1 = xb.ConstI64(1);
        const SsaValueId xc2 = xb.ConstI64(2);
        const SsaValueId xc6 = xb.ConstI64(6);
        const SsaValueId xc63 = xb.ConstI64(63);
        const SsaValueId x_vals =
            xb.DescLoad(xdarg, offsetof(Desc, vals), SsaType::Ptr(xa_in));
        const SsaValueId x_nulls =
            xb.DescLoad(xdarg, offsetof(Desc, nulls), SsaType::Ptr(xa_in));
        const SsaValueId x_op =
            xb.DescLoad(xdarg, offsetof(Desc, order_p), SsaType::Ptr(xa_in));
        const SsaValueId x_ob =
            xb.DescLoad(xdarg, offsetof(Desc, out_bits), SsaType::Ptr(xa_ob));
        const SsaValueId x_on =
            xb.DescLoad(xdarg, offsetof(Desc, out_nulls), SsaType::Ptr(xa_on));
        const SsaValueId x_rlo =
            xb.DescLoad(xdarg, offsetof(Desc, rel_lo), SsaType::I64());
        const SsaValueId x_rhi =
            xb.DescLoad(xdarg, offsetof(Desc, rel_hi), SsaType::I64());
        auto ih_xempty =
            xb.BeginIf("wsx.emp", xb.ICmp(SsaCmpPred::kUGe, x_start, x_rhi), {},
                       SsaBranchHint::kUnlikely);
        xb.Return(xc1);
        xb.EndIf(ih_xempty);
        const SsaValueId x_is_avg = xb.ICmp(
            SsaCmpPred::kNe,
            xb.And(xb.LShr(xb.DescLoad(xdarg, offsetof(Desc, mode_flags),
                                       SsaType::I64()),
                           xc2),
                   xb.ConstI64(3)),
            xc0);
        const SsaValueId x_seed0 = xb.ICmp(
            SsaCmpPred::kNe,
            xb.And(
                xb.Load(
                    xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, flags)),
                           1),
                    SsaType::I64(), 8),
                xc2),
            xc0);
        const SsaValueId x_av0 = xb.Load(
            xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, sum_bits)), 1),
            SsaType::I64(), 8);
        const SsaValueId x_ac0 = xb.Load(
            xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, cnt)), 1),
            SsaType::I64(), 8);
        auto x_ex_ptr = [&] {
          return xb.Load(
              xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, exact_sum)),
                     1),
              SsaType::Ptr(xa_exact), 8);
        };
        auto x_add = [&](SsaValueId bits) {
          const SsaValueId ok =
              xb.CallCold(x_add_sp, std::array{x_ex_ptr(), bits, xc1});
          auto ih = xb.BeginIf("wsx.oom", xb.ICmp(SsaCmpPred::kEq, ok, xc0), {},
                               SsaBranchHint::kUnlikely);
          xb.Return(xb.ConstI64(-1LL));
          xb.EndIf(ih);
        };
        auto xl = xb.BeginLoop(SsaRegionKind::kLoopVec, "wsx", x_start, x_rhi,
                               std::array{x_word0, x_ac0, x_seed0}, 1, 0, 0,
                               true, true);
        const SsaValueId valid =
            xb.Not(xb.LoadBit(x_nulls, xl.iv, 1, /*maybe_absent=*/true));
        auto ih_v = xb.BeginIf("wsx.v", valid,
                               std::array{SsaType::I64(), SsaType::Bool()});
        auto ih_sd = xb.BeginIf("wsx.sd", xb.Not(xl.carried[2]), {},
                                SsaBranchHint::kUnlikely);
        auto ih_nz =
            xb.BeginIf("wsx.nz", xb.ICmp(SsaCmpPred::kNe, xl.carried[1], xc0));
        x_add(x_av0);
        xb.EndIf(ih_nz);
        xb.EndIf(ih_sd);
        x_add(xb.LoadAt(x_vals, xl.iv, SsaType::I64(), 8));
        xb.BeginElse(
            ih_v, std::array{xb.Add(xl.carried[1], xc1), xb.ConstBool(true)});
        const auto v_out =
            xb.EndIf(ih_v, std::array{xl.carried[1], xl.carried[2]});
        const SsaValueId nl = xb.ICmp(SsaCmpPred::kEq, v_out[0], xc0);
        auto ih_fn = xb.BeginIf("wsx.fn", nl, std::array{SsaType::I64()});
        xb.BeginElse(ih_fn, std::array{xc0});
        auto ih_fr = xb.BeginIf("wsx.fr", v_out[1], std::array{SsaType::I64()});
        const SsaValueId rb = xb.CallCold(x_round_sp, std::array{x_ex_ptr()});
        xb.BeginElse(ih_fr, std::array{rb});
        const SsaValueId sb = xb.EndIf(ih_fr, std::array{x_av0})[0];
        auto ih_fa = xb.BeginIf("wsx.fa", x_is_avg, std::array{SsaType::I64()});
        const SsaValueId avg_b =
            xb.BitCast(xb.FDiv(xb.BitCast(sb, SsaType::F64()),
                               xb.UIToFP(v_out[0], SsaType::F64())),
                       SsaType::I64());
        xb.BeginElse(ih_fa, std::array{avg_b});
        const SsaValueId res_b = xb.EndIf(ih_fa, std::array{sb})[0];
        const SsaValueId fbits = xb.EndIf(ih_fn, std::array{res_b})[0];
        auto ih_o = xb.BeginIf("wsx.o", xb.IsNotNullPtr(x_op),
                               std::array{SsaType::I64()});
        xb.BeginElse(ih_o, std::array{order_at(xb, x_op, xl.iv)});
        const SsaValueId dst = xb.EndIf(ih_o, std::array{xl.iv})[0];
        xb.StoreAt(x_ob, dst, fbits, 8);
        const SsaValueId rel0 = xb.Sub(xl.iv, x_rlo);
        const SsaValueId bpos = xb.And(rel0, xc63);
        const SsaValueId w1 =
            xb.Or(xl.carried[0], xb.Shl(xb.ZExt(nl, SsaType::I64()), bpos));
        const SsaValueId flush = xb.ICmp(SsaCmpPred::kEq, bpos, xc63);
        auto ih_fl = xb.BeginIf("wsx.fl", flush, {}, SsaBranchHint::kUnlikely);
        xb.StoreAt(x_on, xb.LShr(rel0, xc6), w1, 8);
        xb.EndIf(ih_fl);
        const auto res = xb.EndLoop(
            xl, std::array{xb.Select(flush, xc0, w1), v_out[0], v_out[1]});
        const SsaValueId count = xb.Sub(x_rhi, x_rlo);
        auto ih_tail = xb.BeginIf(
            "wsx.flt", xb.ICmp(SsaCmpPred::kNe, xb.And(count, xc63), xc0));
        xb.StoreAt(x_on, xb.LShr(count, xc6), res[0], 8);
        xb.EndIf(ih_tail);
        xb.Store(
            xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, win_hi)), 1),
            x_rhi, 8);
        xb.Store(xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, cnt)), 1),
                 res[1], 8);
        xb.Store(
            xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, sum_bits)), 1),
            xb.Select(res[2], xc0, x_av0), 8);
        const SsaValueId x_fl_post = xb.Load(
            xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, flags)), 1),
            SsaType::I64(), 8);
        const SsaValueId nf = xb.Or(xb.And(x_fl_post, xb.ConstI64(~int64_t{2})),
                                    xb.Select(res[2], xc2, xc0));
        xb.Store(
            xb.Gep(xst, xb.ConstI64(offsetof(WindowDoubleState, flags)), 1), nf,
            8);
        xb.Return(xc1);
      }
      const uint32_t exact_tail_idx = b.AddHelper(std::move(xb).Finish());

      auto ih_go_ex = b.BeginIf("ws.goex", b.Or(b.Not(allow_ts), init_exact),
                                {}, SsaBranchHint::kUnlikely);
      b.Return(
          b.CallInternal(exact_tail_idx, std::array{darg, st, rel_lo, c0}));
      b.EndIf(ih_go_ex);

      const SsaValueId c6 = b.ConstI64(6);
      const SsaValueId c63 = b.ConstI64(63);
      const SsaValueId order_p =
          b.DescLoad(darg, offsetof(Desc, order_p), SsaType::Ptr(a_in));
      const SsaValueId out_bits =
          b.DescLoad(darg, offsetof(Desc, out_bits), SsaType::Ptr(a_ob));
      const SsaValueId out_nulls =
          b.DescLoad(darg, offsetof(Desc, out_nulls), SsaType::Ptr(a_on));
      auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, "ws.ru", rel_lo, rel_hi,
                            std::array{c0, init_a_val, init_a_cnt}, 1, 0, 0,
                            true, true);
      const SsaValueId rel = lh.iv;
      const SsaValueId rel0 = b.Sub(rel, rel_lo);
      const SsaValueId valid =
          b.Not(b.LoadBit(nulls, rel, 1, /*maybe_absent=*/true));
      auto ih_v =
          b.BeginIf("ws.v", valid, std::array{SsaType::I64(), SsaType::I64()},
                    SsaBranchHint::kLikely);
      const SsaValueId ev = b.LoadAt(vals, rel, SsaType::I64(), 8);
      const SsaValueId is_first = b.ICmp(SsaCmpPred::kEq, lh.carried[2], c0);
      const SsaValueId ts =
          b.TwoSumAdd(b.BitCast(lh.carried[1], SsaType::F64()),
                      b.BitCast(ev, SsaType::F64()));
      const SsaValueId ts_ok = b.RegionResult(ts, 1, SsaType::Bool());
      const SsaValueId ok = b.Select(is_first, b.IsFinite(ev), ts_ok);
      auto ih_fail =
          b.BeginIf("ws.tsf", b.Not(ok), {}, SsaBranchHint::kUnlikely);
      st_st(lh.carried[1], offsetof(WindowDoubleState, sum_bits), 0);
      st_st(lh.carried[2], offsetof(WindowDoubleState, cnt), 0);
      b.Return(b.CallInternal(exact_tail_idx,
                              std::array{darg, st, rel, lh.carried[0]}));
      b.EndIf(ih_fail);
      b.BeginElse(ih_v, std::array{b.Select(is_first, ev, ts),
                                   b.Add(lh.carried[2], c1)});
      const auto ns = b.EndIf(ih_v, std::array{lh.carried[1], lh.carried[2]});
      const SsaValueId nl = b.ICmp(SsaCmpPred::kEq, ns[1], c0);
      auto ih_fn = b.BeginIf("ws.fn", nl, std::array{SsaType::I64()});
      b.BeginElse(ih_fn, std::array{c0});
      auto ih_fa = b.BeginIf("ws.fa", is_avg, std::array{SsaType::I64()});
      const SsaValueId avg_b =
          b.BitCast(b.FDiv(b.BitCast(ns[0], SsaType::F64()),
                           b.UIToFP(ns[1], SsaType::F64())),
                    SsaType::I64());
      b.BeginElse(ih_fa, std::array{avg_b});
      const SsaValueId res_b = b.EndIf(ih_fa, std::array{ns[0]})[0];
      const SsaValueId fbits = b.EndIf(ih_fn, std::array{res_b})[0];
      auto ih_o = b.BeginIf("ws.o", b.IsNotNullPtr(order_p),
                            std::array{SsaType::I64()});
      b.BeginElse(ih_o, std::array{order_at(b, order_p, rel)});
      const SsaValueId dst = b.EndIf(ih_o, std::array{rel})[0];
      b.StoreAt(out_bits, dst, fbits, 8);
      const SsaValueId bpos = b.And(rel0, c63);
      const SsaValueId w1 =
          b.Or(lh.carried[0], b.Shl(b.ZExt(nl, SsaType::I64()), bpos));
      const SsaValueId flush = b.ICmp(SsaCmpPred::kEq, bpos, c63);
      auto ih_fl = b.BeginIf("ws.ru.fl", flush, {}, SsaBranchHint::kUnlikely);
      b.StoreAt(out_nulls, b.LShr(rel0, c6), w1, 8);
      b.EndIf(ih_fl);
      const auto r =
          b.EndLoop(lh, std::array{b.Select(flush, c0, w1), ns[0], ns[1]});
      const SsaValueId count = b.Sub(rel_hi, rel_lo);
      auto ih_tail = b.BeginIf("ws.ru.flt",
                               b.ICmp(SsaCmpPred::kNe, b.And(count, c63), c0));
      b.StoreAt(out_nulls, b.LShr(count, c6), r[0], 8);
      b.EndIf(ih_tail);
      st_st(rel_hi, offsetof(WindowDoubleState, win_hi), 0);
      st_st(r[2], offsetof(WindowDoubleState, cnt), 0);
      st_st(r[1], offsetof(WindowDoubleState, sum_bits), 0);
      b.Return(c1);
    } else if (frame_slot == 0U) {
      // Frame 0: kRowsUnbounded (DABA extremum).
      const auto r = emit_bitmask_loop_lazy(
          b, rel_lo, rel_hi, ld_out_nulls, c0,
          std::array{init_a_val, init_a_cnt, init_exact}, "ws.ru",
          [&](SsaValueId rel, const vector<SsaValueId>& s)
              -> pair<SsaValueId, vector<SsaValueId>> {
            const auto [ev, ec] = read_elem(rel);
            const auto ns = absorb_prefix(s[0], s[1], s[2], ev, ec);
            const auto [bits, nl] = finalize_val(ns[0], ns[1], ns[2]);
            store_out_val(rel, bits);
            return {nl, {ns[0], ns[1], ns[2]}};
          });
      store_state(rel_hi, r[0], r[1], r[2]);
      b.Return(c1);
    } else {
      // Frame 2: kWholePartition.
      // Outline the multi-partition sweep (`peer_mask != nullptr`) into an
      // internal `preserve_most` helper so single-partition exact accumulation
      // and multi-partition TwoSum/DABA don't compete for GPRs.
      LambSsaBuilder wb(
          is_dbl_scan ? "ws.dbl.wmp" : "ws.daba.wmp", SsaType::I64(),
          is_dbl_scan ? "tinylamb.win_double.wmp" : "tinylamb.win_daba.wmp");
      wb.Program().is_internal = true;
      wb.Program().no_inline = true;
      wb.Program().preserve_most = true;
      const uint8_t wa_desc = wb.AddAliasDomain("desc", true);
      const uint8_t wa_st = wb.AddAliasDomain("state", false);
      const uint8_t wa_in = wb.AddAliasDomain("in", true);
      const uint8_t wa_ob = wb.AddAliasDomain("out_bits", false);
      const uint8_t wa_on = wb.AddAliasDomain("out_nulls", false);
      const SsaValueId wdarg = wb.AddParam(SsaParam{
          .name = "desc",
          .type = SsaType::Ptr(wa_desc),
          .align = alignof(void*),
          .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
          .nonnull = true,
          .noalias = true,
          .readonly = true,
          .nocapture = true,
      });
      const SsaValueId wst = wb.AddParam(SsaParam{
          .name = "state",
          .type = SsaType::Ptr(wa_st),
          .align = alignof(void*),
          .deref_bytes =
              static_cast<uint32_t>(is_dbl_scan ? sizeof(WindowDoubleState)
                                                : sizeof(WindowDabaState)),
          .nonnull = true,
          .noalias = true,
          .nocapture = true,
      });
      {
        const SsaValueId wc0 = wb.ConstI64(0);
        const SsaValueId wc1 = wb.ConstI64(1);
        const SsaValueId wc2 = wb.ConstI64(2);
        const SsaValueId wc6 = wb.ConstI64(6);
        const SsaValueId wc63 = wb.ConstI64(63);
        const SsaValueId w_rlo =
            wb.DescLoad(wdarg, offsetof(Desc, rel_lo), SsaType::I64());
        const SsaValueId w_rhi =
            wb.DescLoad(wdarg, offsetof(Desc, rel_hi), SsaType::I64());
        // Natural nested partition loop separates read-phase fields (`vals`,
        // `nulls`, `peer_mask`, `peer_base`, `allow_ts`) from fill-phase fields
        // (`order_p`, `out_bits`, `out_nulls`, `word`).
        auto out_w = wb.BeginWhile("ws.wmpo", std::array{w_rlo, wc0});
        wb.BreakIf(wb.ICmp(SsaCmpPred::kUGe, out_w.carried[0], w_rhi),
                   std::array{out_w.carried[0], out_w.carried[1]});
        SsaValueId part_hi = out_w.carried[0];
        SsaValueId p_av = wc0;
        SsaValueId p_ac = wc0;
        {
          const SsaValueId w_vals =
              wb.DescLoad(wdarg, offsetof(Desc, vals), SsaType::Ptr(wa_in));
          const SsaValueId w_nulls =
              wb.DescLoad(wdarg, offsetof(Desc, nulls), SsaType::Ptr(wa_in));
          const SsaValueId w_pm = wb.DescLoad(wdarg, offsetof(Desc, peer_mask),
                                              SsaType::Ptr(wa_in));
          const SsaValueId w_pb =
              wb.DescLoad(wdarg, offsetof(Desc, peer_base), SsaType::I64());
          const SsaValueId w_sub =
              wb.And(wb.LShr(wb.DescLoad(wdarg, offsetof(Desc, mode_flags),
                                         SsaType::I64()),
                             wc2),
                     wb.ConstI64(3));
          const SsaValueId w_ext_dbl =
              is_dbl_scan ? wb.ConstBool(false)
                          : wb.ICmp(SsaCmpPred::kUGe, w_sub, wc2);
          const SsaValueId w_ext_max =
              is_dbl_scan ? wb.ConstBool(false)
                          : wb.ICmp(SsaCmpPred::kNe, wb.And(w_sub, wc1), wc0);
          const SsaValueId w_allow_ts =
              is_dbl_scan
                  ? wb.ICmp(
                        SsaCmpPred::kNe,
                        wb.And(wb.Load(wb.Gep(wst,
                                              wb.ConstI64(offsetof(
                                                  WindowDoubleState, flags)),
                                              1),
                                       SsaType::I64(), 8),
                               wc1),
                        wc0)
                  : wb.ConstBool(false);
          auto pw =
              wb.BeginWhile("ws.mph", std::array{out_w.carried[0], wc0, wc0});
          const SsaValueId valid = wb.Not(
              wb.LoadBit(w_nulls, pw.carried[0], 1, /*maybe_absent=*/true));
          auto ih_lv = wb.BeginIf("ws.mplv", valid, std::array{SsaType::I64()});
          const SsaValueId raw =
              wb.LoadAt(w_vals, pw.carried[0], SsaType::I64(), 8);
          if (!is_dbl_scan) {
            auto ih_nan = wb.BeginIf(
                "ws.mpok",
                wb.And(w_ext_dbl, wb.IsNaN(wb.BitCast(raw, SsaType::F64()))),
                {}, SsaBranchHint::kUnlikely);
            wb.Return(wc0);
            wb.EndIf(ih_nan);
          }
          wb.BeginElse(ih_lv, std::array{raw});
          const SsaValueId ev = wb.EndIf(ih_lv, std::array{wc0})[0];
          SsaValueId nav = pw.carried[1];
          SsaValueId nac = pw.carried[2];
          if (!is_dbl_scan) {
            auto ih_v = wb.BeginIf("ws.mpv", valid,
                                   std::array{SsaType::I64(), SsaType::I64()});
            auto ih_ed =
                wb.BeginIf("ws.mped", w_ext_dbl, std::array{SsaType::Bool()});
            const SsaValueId cf = wb.BitCast(ev, SsaType::F64());
            const SsaValueId rf = wb.BitCast(nav, SsaType::F64());
            const SsaValueId fb =
                wb.Select(w_ext_max, wb.FCmp(SsaCmpPred::kOGt, cf, rf),
                          wb.FCmp(SsaCmpPred::kOLt, cf, rf));
            wb.BeginElse(ih_ed, std::array{fb});
            const SsaValueId ib =
                wb.Select(w_ext_max, wb.ICmp(SsaCmpPred::kSGt, ev, nav),
                          wb.ICmp(SsaCmpPred::kSLt, ev, nav));
            const SsaValueId bet = wb.EndIf(ih_ed, std::array{ib})[0];
            const SsaValueId take =
                wb.Or(wb.ICmp(SsaCmpPred::kEq, nac, wc0), bet);
            wb.BeginElse(ih_v, std::array{wb.Select(take, ev, nav), wc1});
            const auto vo = wb.EndIf(ih_v, std::array{nav, nac});
            nav = vo[0];
            nac = vo[1];
          } else {
            auto ih_v = wb.BeginIf("ws.mpv", valid,
                                   std::array{SsaType::I64(), SsaType::I64()});
            const SsaValueId is_first = wb.ICmp(SsaCmpPred::kEq, nac, wc0);
            const SsaValueId ts = wb.TwoSumAdd(wb.BitCast(nav, SsaType::F64()),
                                               wb.BitCast(ev, SsaType::F64()));
            const SsaValueId ts_ok = wb.RegionResult(ts, 1, SsaType::Bool());
            const SsaValueId ok =
                wb.And(w_allow_ts, wb.Select(is_first, wb.IsFinite(ev), ts_ok));
            auto ih_ok =
                wb.BeginIf("ws.mpok", wb.Not(ok), {}, SsaBranchHint::kUnlikely);
            wb.Return(wc0);
            wb.EndIf(ih_ok);
            wb.BeginElse(ih_v, std::array{wb.Select(is_first, ev, ts),
                                          wb.Add(nac, wc1)});
            const auto vo = wb.EndIf(ih_v, std::array{nav, nac});
            nav = vo[0];
            nac = vo[1];
          }
          const SsaValueId pi1 = wb.Add(pw.carried[0], wc1);
          wb.BreakIf(wb.ICmp(SsaCmpPred::kUGe, pi1, w_rhi),
                     std::array{pi1, nav, nac});
          const SsaValueId is_next =
              wb.LoadBit(w_pm, wb.Add(w_pb, pi1), 1, false);
          wb.BreakIf(is_next, std::array{pi1, nav, nac});
          const auto p_out = wb.EndLoop(pw, std::array{pi1, nav, nac});
          part_hi = p_out[0];
          p_av = p_out[1];
          p_ac = p_out[2];
        }
        const SsaValueId fnl = wb.ICmp(SsaCmpPred::kEq, p_ac, wc0);
        SsaValueId fbits = wb.Select(fnl, wc0, p_av);
        if (is_dbl_scan) {
          const SsaValueId w_is_avg = wb.ICmp(
              SsaCmpPred::kNe,
              wb.And(wb.LShr(wb.DescLoad(wdarg, offsetof(Desc, mode_flags),
                                         SsaType::I64()),
                             wc2),
                     wb.ConstI64(3)),
              wc0);
          auto ih_fn = wb.BeginIf("ws.mpfn", fnl, std::array{SsaType::I64()});
          wb.BeginElse(ih_fn, std::array{wc0});
          auto ih_fa =
              wb.BeginIf("ws.mpfa", w_is_avg, std::array{SsaType::I64()});
          const SsaValueId avg_b =
              wb.BitCast(wb.FDiv(wb.BitCast(p_av, SsaType::F64()),
                                 wb.UIToFP(p_ac, SsaType::F64())),
                         SsaType::I64());
          wb.BeginElse(ih_fa, std::array{avg_b});
          const auto fa_o = wb.EndIf(ih_fa, std::array{p_av});
          fbits = wb.EndIf(ih_fn, std::array{fa_o[0]})[0];
        }
        const SsaValueId w_op =
            wb.DescLoad(wdarg, offsetof(Desc, order_p), SsaType::Ptr(wa_in));
        const SsaValueId w_ob =
            wb.DescLoad(wdarg, offsetof(Desc, out_bits), SsaType::Ptr(wa_ob));
        const SsaValueId w_on =
            wb.DescLoad(wdarg, offsetof(Desc, out_nulls), SsaType::Ptr(wa_on));
        auto fl = wb.BeginLoop(
            SsaRegionKind::kLoopVec, "ws.mpf", out_w.carried[0], part_hi,
            std::array{out_w.carried[1]}, 1, 0, 0, true, true);
        auto ih_o = wb.BeginIf("ws.mpo", wb.IsNotNullPtr(w_op),
                               std::array{SsaType::I64()});
        wb.BeginElse(ih_o, std::array{order_at(wb, w_op, fl.iv)});
        const SsaValueId dst = wb.EndIf(ih_o, std::array{fl.iv})[0];
        wb.StoreAt(w_ob, dst, fbits, 8);
        const SsaValueId rel0 = wb.Sub(fl.iv, w_rlo);
        const SsaValueId bpos = wb.And(rel0, wc63);
        const SsaValueId w1 =
            wb.Or(fl.carried[0], wb.Shl(wb.ZExt(fnl, SsaType::I64()), bpos));
        const SsaValueId flush = wb.ICmp(SsaCmpPred::kEq, bpos, wc63);
        auto ih_fl = wb.BeginIf("ws.mpfl", flush, {}, SsaBranchHint::kUnlikely);
        wb.StoreAt(w_on, wb.LShr(rel0, wc6), w1, 8);
        wb.EndIf(ih_fl);
        const auto f_out =
            wb.EndLoop(fl, std::array{wb.Select(flush, wc0, w1)});
        const auto o_out = wb.EndLoop(out_w, std::array{part_hi, f_out[0]});
        const SsaValueId count = wb.Sub(w_rhi, w_rlo);
        auto ih_tail = wb.BeginIf(
            "ws.mpflt", wb.ICmp(SsaCmpPred::kNe, wb.And(count, wc63), wc0));
        wb.StoreAt(
            wb.DescLoad(wdarg, offsetof(Desc, out_nulls), SsaType::Ptr(wa_on)),
            wb.LShr(count, wc6), o_out[1], 8);
        wb.EndIf(ih_tail);
        wb.Return(wc1);
      }
      const uint32_t wmp_helper_idx = b.AddHelper(std::move(wb).Finish());

      const SsaValueId pm_w =
          b.DescLoad(darg, offsetof(Desc, peer_mask), SsaType::Ptr(a_in));
      auto ih_mp = b.BeginIf("ws.mp", b.IsNotNullPtr(pm_w), {},
                             SsaBranchHint::kUnlikely);
      b.Return(b.CallInternal(wmp_helper_idx, std::array{darg, st}));
      b.EndIf(ih_mp);

      // Single-partition kWholePartition (exact ExactF64Sum supported).
      const SsaValueId init_whi = ld_st(offsetof(WindowDoubleState, win_hi),
                                        offsetof(WindowDabaState, win_hi));
      auto ih_acc =
          b.BeginIf("ws.wa", b.ICmp(SsaCmpPred::kULt, init_whi, rel_hi),
                    std::array{SsaType::I64(), SsaType::I64(), SsaType::Bool(),
                               SsaType::I64()});
      {
        const SsaValueId from = b.Select(
            b.ICmp(SsaCmpPred::kULt, init_whi, rel_lo), rel_lo, init_whi);
        auto al = b.BeginLoop(SsaRegionKind::kLoopVec, "ws.wal", from, rel_hi,
                              std::array{init_a_val, init_a_cnt, init_exact}, 1,
                              0, 0, true, true);
        const auto [ev, ec] = read_elem(al.iv);
        const auto ns =
            absorb_prefix(al.carried[0], al.carried[1], al.carried[2], ev, ec);
        const auto ar = b.EndLoop(al, std::array{ns[0], ns[1], ns[2]});
        b.BeginElse(ih_acc, std::array{ar[0], ar[1], ar[2], rel_hi});
      }
      const auto acc_out = b.EndIf(
          ih_acc, std::array{init_a_val, init_a_cnt, init_exact, init_whi});
      store_state(acc_out[3], acc_out[0], acc_out[1], acc_out[2]);
      const SsaValueId out_bits_w =
          b.DescLoad(darg, offsetof(Desc, out_bits), SsaType::Ptr(a_ob));
      auto ih_we = b.BeginIf("ws.we", b.IsNotNullPtr(out_bits_w));
      {
        const auto [fbits, fnl] =
            finalize_val(acc_out[0], acc_out[1], acc_out[2]);
        (void)emit_bitmask_loop_lazy(
            b, rel_lo, rel_hi, ld_out_nulls, c0, {}, "ws.wel",
            [&](SsaValueId rel, const vector<SsaValueId>&)
                -> pair<SsaValueId, vector<SsaValueId>> {
              store_out_val(rel, fbits);
              return {fnl, {}};
            });
      }
      b.EndIf(ih_we);
      b.Return(c1);
    }
    return std::move(b).Finish();
  }

  if (kernel != kFixedRows) return std::nullopt;
  // Slots 3, 12..16: `tinylamb_win_rows_*` columnar O(1) add/sub in exact i128.
  using Desc = WinFixedRowsDesc;
  using State = WindowFixedRowsState;
  const bool has_nulls = (frame_slot & 1U) != 0U;
  const auto kind = static_cast<WindowFixedRowsKind>(frame_slot >> 1U);
  const bool reads_value = kind != WindowFixedRowsKind::kCountCol;
  LambSsaBuilder b(kWinKernelSyms[WinRowsSlot(kind, has_nulls)], SsaType::I64(),
                   "tinylamb.win_rows");
  // Emits one complete `kFixedRows` function body specialized on `ordered`
  // (`order_p != nullptr` vs direct `out_bits[rel_lo + row]`). Splitting the
  // rare direct path into a `noinline` tail-called helper keeps both loops
  // spill-light (< 6% %rsp) with zero per-row call overhead.
  auto emit_fixed_rows_fn = [&](LambSsaBuilder& eb, bool ordered,
                                uint32_t direct_fn_idx) {
    const uint8_t ea_desc = eb.AddAliasDomain("desc", /*readonly=*/true);
    const uint8_t ea_st = eb.AddAliasDomain("state", /*readonly=*/false);
    const uint8_t ea_in = eb.AddAliasDomain("in", /*readonly=*/true);
    const uint8_t ea_ob = eb.AddAliasDomain("out_bits", /*readonly=*/false);
    const uint8_t ea_on = eb.AddAliasDomain("out_nulls", /*readonly=*/false);
    const SsaValueId edarg = eb.AddParam(SsaParam{
        .name = "desc",
        .type = SsaType::Ptr(ea_desc),
        .align = alignof(void*),
        .deref_bytes = static_cast<uint32_t>(sizeof(Desc)),
        .nonnull = true,
        .noalias = true,
        .readonly = true,
        .nocapture = true,
    });
    const SsaValueId order_rows_p =
        ordered ? eb.DescLoad(edarg, offsetof(Desc, order_rows),
                              SsaType::Ptr(ea_in))
                : kInvalidSsaValue;
    if (ordered && direct_fn_idx != UINT32_MAX) {
      auto ih_dir = eb.BeginIf("wrr.dir", eb.IsNullPtr(order_rows_p), {},
                               SsaBranchHint::kUnlikely);
      eb.Return(eb.CallInternal(direct_fn_idx, std::array{edarg}));
      eb.EndIf(ih_dir);
    }

    const SsaValueId ec0 = eb.ConstI64(0);
    const SsaValueId ec1 = eb.ConstI64(1);
    const SsaValueId rows =
        eb.DescLoad(edarg, offsetof(Desc, rows), SsaType::I64());
    if (!reads_value) {
      const SsaValueId nwords =
          eb.LShr(eb.Add(rows, eb.ConstI64(63)), eb.ConstI64(6));
      const SsaValueId on_p =
          eb.DescLoad(edarg, offsetof(Desc, out_nulls), SsaType::Ptr(ea_on));
      auto zl = eb.BeginLoop(SsaRegionKind::kLoopVec, "wrr.zn", ec0, nwords, {},
                             1, 0, 0, true, false);
      eb.StoreAt(on_p, zl.iv, ec0, 8);
      (void)eb.EndLoop(zl, {});
    }
    const SsaValueId lo_base =
        eb.DescLoad(edarg, offsetof(Desc, lo_base), SsaType::I64());
    const SsaValueId vals =
        reads_value
            ? eb.DescLoad(edarg, offsetof(Desc, vals), SsaType::Ptr(ea_in))
            : kInvalidSsaValue;
    const SsaValueId nulls =
        has_nulls
            ? eb.DescLoad(edarg, offsetof(Desc, nulls), SsaType::Ptr(ea_in))
            : kInvalidSsaValue;

    const SsaValueId est_in =
        eb.DescLoad(edarg, offsetof(Desc, state), SsaType::Ptr(ea_st));
    const SsaValueId init_wlo =
        eb.Load(eb.Gep(est_in, eb.ConstI64(offsetof(State, win_lo)), 1),
                SsaType::I64(), 8);
    const SsaValueId init_whi =
        eb.Load(eb.Gep(est_in, eb.ConstI64(offsetof(State, win_hi)), 1),
                SsaType::I64(), 8);

    auto body = [&](SsaValueId row, const vector<SsaValueId>& s)
        -> pair<SsaValueId, vector<SsaValueId>> {
      const SsaValueId cur_lo = s[0];
      const SsaValueId prev_lo = s[1];
      const SsaValueId prev_hi = s[2];
      const SsaValueId m_val =
          eb.DescLoad(edarg, offsetof(Desc, m), SsaType::I64());
      const SsaValueId frame_span =
          eb.DescLoad(edarg, offsetof(Desc, frame_span), SsaType::I64());
      const SsaValueId wlo = emit_clamp_i64(eb, cur_lo, m_val);
      // Caller guarantees `sd <= ed` (`frame_span >= 1`), so `whi >= wlo`.
      const SsaValueId whi =
          emit_clamp_i64(eb, eb.Add(cur_lo, frame_span), m_val);
      SsaValueId cnt = eb.Sub(whi, wlo);
      SsaValueId sum = kInvalidSsaValue;
      if (has_nulls || reads_value) {
        const SsaValueId jump = eb.ICmp(SsaCmpPred::kULt, prev_hi, wlo);
        const SsaValueId lo0 = eb.Select(jump, wlo, prev_lo);
        const SsaValueId hi0 = eb.Select(jump, wlo, prev_hi);
        vector<SsaValueId> acc;
        for (size_t k = 3; k < s.size(); ++k) {
          const SsaType kty = eb.Program().insts[s[k]].type;
          acc.push_back(eb.Select(jump, eb.ConstI(kty, 0), s[k]));
        }
        auto slide = [&](SsaValueId lo, SsaValueId hi,
                         const vector<SsaValueId>& init, bool is_add,
                         const char* tag) {
          auto step = [&](SsaValueId x, SsaValueId delta) {
            return is_add ? eb.Add(x, delta) : eb.Sub(x, delta);
          };
          auto sl = eb.BeginLoop(SsaRegionKind::kLoopVec, tag, lo, hi, init, 1,
                                 0, 0, true, true);
          vector<SsaValueId> next;
          SsaValueId valid = kInvalidSsaValue;
          if (has_nulls) {
            valid = eb.Not(eb.LoadBit(nulls, sl.iv, 1, false));
            next.push_back(step(sl.carried[0], eb.ZExt(valid, SsaType::I64())));
          }
          if (reads_value) {
            SsaValueId v = kInvalidSsaValue;
            if (valid == kInvalidSsaValue) {
              v = eb.LoadAt(vals, sl.iv, SsaType::I64(), 8);
            } else {
              auto ih_lv =
                  eb.BeginIf("wrr.lv", valid, std::array{SsaType::I64()});
              eb.BeginElse(
                  ih_lv, std::array{eb.LoadAt(vals, sl.iv, SsaType::I64(), 8)});
              v = eb.EndIf(ih_lv, std::array{ec0})[0];
            }
            next.push_back(
                step(sl.carried[next.size()], eb.SExt(v, SsaType::I128())));
          }
          return eb.EndLoop(sl, next);
        };
        const auto added = slide(hi0, whi, acc, true, "wrr.add");
        const auto after = slide(lo0, wlo, added, false, "wrr.sub");
        if (has_nulls) cnt = after[0];
        if (reads_value) sum = after.back();
      }
      SsaValueId is_null = eb.ConstBool(false);
      SsaValueId value = cnt;
      if (reads_value) {
        is_null = eb.ICmp(SsaCmpPred::kEq, cnt, ec0);
        const SsaValueId sum64 = eb.Trunc(sum, SsaType::I64());
        if (kind == WindowFixedRowsKind::kSumInt) {
          auto ih_ok = eb.BeginIf(
              "wrr.ok",
              eb.ICmp(SsaCmpPred::kNe, eb.SExt(sum64, SsaType::I128()), sum),
              {}, SsaBranchHint::kUnlikely);
          eb.Return(ec0);
          eb.EndIf(ih_ok);
          value = sum64;
        } else {
          // Single-branch exact check for `sum in [-2^53, +2^53]`:
          // `hi_diff == 0` iff `sext(sum64) == sum`, and
          // `((|sum64| - (sum64 != 0)) >> 53) == 0` iff `|sum64| <= 2^53`.
          // Zero 64-bit `movabs` bounds and a single `wrr.ok` branch.
          const SsaValueId sum_hi = eb.Trunc(
              eb.LShr(sum, eb.ConstI(SsaType::I128(), 64)), SsaType::I64());
          const SsaValueId sign = eb.AShr(sum64, eb.ConstI64(63));
          const SsaValueId hi_diff = eb.Xor(sum_hi, sign);
          const SsaValueId mag = eb.Sub(eb.Xor(sum64, sign), sign);
          const SsaValueId nz =
              eb.ZExt(eb.ICmp(SsaCmpPred::kNe, sum64, ec0), SsaType::I64());
          const SsaValueId mag_hi = eb.LShr(eb.Sub(mag, nz), eb.ConstI64(53));
          auto ih_ok = eb.BeginIf(
              "wrr.ok", eb.ICmp(SsaCmpPred::kNe, eb.Or(hi_diff, mag_hi), ec0),
              {}, SsaBranchHint::kUnlikely);
          eb.Return(ec0);
          eb.EndIf(ih_ok);
          const SsaValueId avg = eb.FDiv(eb.SIToFP(sum64, SsaType::F64()),
                                         eb.SIToFP(cnt, SsaType::F64()));
          value = eb.Select(is_null, ec0, eb.BitCast(avg, SsaType::I64()));
        }
      }
      vector<SsaValueId> now{eb.Add(cur_lo, ec1), wlo, whi};
      if (has_nulls) now.push_back(cnt);
      if (reads_value) now.push_back(sum);
      const SsaValueId dst =
          ordered ? order_at(eb,
                             eb.DescLoad(edarg, offsetof(Desc, order_rows),
                                         SsaType::Ptr(ea_in)),
                             row)
                  : row;
      eb.StoreAt(
          eb.DescLoad(edarg, offsetof(Desc, out_rows), SsaType::Ptr(ea_ob)),
          dst, value, 8);
      return {is_null, now};
    };

    vector<SsaValueId> inits{lo_base, init_wlo, init_whi};
    if (has_nulls) {
      inits.push_back(
          eb.Load(eb.Gep(est_in, eb.ConstI64(offsetof(State, cnt)), 1),
                  SsaType::I64(), 8));
    }
    if (reads_value) {
      const SsaValueId slo =
          eb.Load(eb.Gep(est_in, eb.ConstI64(offsetof(State, sum_lo)), 1),
                  SsaType::I64(), 8);
      const SsaValueId shi =
          eb.Load(eb.Gep(est_in, eb.ConstI64(offsetof(State, sum_hi)), 1),
                  SsaType::I64(), 8);
      const SsaValueId sum128 = eb.Or(eb.ZExt(slo, SsaType::I128()),
                                      eb.Shl(eb.ZExt(shi, SsaType::I128()),
                                             eb.ConstI(SsaType::I128(), 64)));
      inits.push_back(sum128);
    }
    const size_t sum_at = has_nulls ? 4U : 3U;

    vector<SsaValueId> res;
    if (!reads_value) {
      auto rl = eb.BeginLoop(SsaRegionKind::kLoopVec, "wrr", ec0, rows, inits,
                             1, 0, 0, true, true);
      auto [nl, nxt] = body(rl.iv, rl.carried);
      (void)nl;
      res = eb.EndLoop(rl, nxt);
    } else {
      res = emit_bitmask_loop_lazy(
          eb, ec0, rows,
          [&] {
            return eb.DescLoad(edarg, offsetof(Desc, out_nulls),
                               SsaType::Ptr(ea_on));
          },
          ec0, inits, "wrr", body, /*inline_tail_flush=*/true);
    }

    const SsaValueId est_out =
        eb.DescLoad(edarg, offsetof(Desc, state), SsaType::Ptr(ea_st));
    eb.Store(eb.Gep(est_out, eb.ConstI64(offsetof(State, win_lo)), 1), res[1],
             8);
    eb.Store(eb.Gep(est_out, eb.ConstI64(offsetof(State, win_hi)), 1), res[2],
             8);
    eb.Store(eb.Gep(est_out, eb.ConstI64(offsetof(State, cnt)), 1),
             has_nulls ? res[3] : eb.Sub(res[2], res[1]), 8);
    if (reads_value) {
      const SsaValueId slo = eb.Trunc(res[sum_at], SsaType::I64());
      const SsaValueId shi = eb.Trunc(
          eb.LShr(res[sum_at], eb.ConstI(SsaType::I128(), 64)), SsaType::I64());
      eb.Store(eb.Gep(est_out, eb.ConstI64(offsetof(State, sum_lo)), 1), slo,
               8);
      eb.Store(eb.Gep(est_out, eb.ConstI64(offsetof(State, sum_hi)), 1), shi,
               8);
    }
    eb.Return(ec1);
  };

  LambSsaBuilder db("wrr.direct", SsaType::I64(), "tinylamb.win_rows.direct");
  db.Program().is_internal = true;
  db.Program().no_inline = true;
  emit_fixed_rows_fn(db, /*ordered=*/false, UINT32_MAX);
  const uint32_t direct_fn_idx = b.AddHelper(std::move(db).Finish());

  emit_fixed_rows_fn(b, /*ordered=*/true, direct_fn_idx);
  return std::move(b).Finish();
}

CompiledModPtr EmitWindowKernelModule(uint8_t slot, JitCompileTier tier) {
  if (slot >= kWinSlotCount) return nullptr;
  InitializeLlvm();
  const char* tag = kWinKernelTags[slot];
  using K = JitWindowStage::Kernel;
  const K kernel = slot < 4U    ? static_cast<K>(slot)
                   : slot < 8U  ? K::kDoubleScan
                   : slot < 12U ? K::kDabaExtremum
                                : K::kFixedRows;
  const auto frame_slot = static_cast<uint8_t>(slot < 4U    ? 0U
                                               : slot < 12U ? (slot - 4U) & 3U
                                                            : slot - 11U);
  const auto feats = tier != JitCompileTier::kTierD
                         ? TryGetHostTargetFeaturesLE()
                         : std::nullopt;
  const uint8_t simd_w =
      static_cast<uint8_t>(feats ? SimdLaneWidth64(*feats) : 1U);
  auto prog = BuildWindowKernelSsa(kernel, frame_slot, simd_w);
  if (!prog) return nullptr;
  LambSsaOptOptions opt;
  opt.target_vec_lanes_64 = simd_w;
  return CompileLambSsaProgram(*prog, tier, tag, opt);
}

LazyKernelFamily& WindowKernels() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const family = new LazyKernelFamily(
      kWinKernelSyms, EmitWindowKernelModule, JitCompileTier::kTierA);
  return *family;
}

void* AcquireWindowKernelSlot(uint8_t slot, CompiledModPtr* out_pin) noexcept {
  CompiledModPtr handle =
      WindowKernels().Acquire(slot, /*allow_async_compile=*/true);
  void* fn =
      handle ? handle->Lookup<void*>(WindowKernels().Sym(slot)) : nullptr;
  if (fn != nullptr && out_pin != nullptr) *out_pin = std::move(handle);
  return fn;
}

void* AcquireWindowKernel(JitWindowStage::Kernel kernel,
                          CompiledModPtr* out_pin) noexcept {
  return AcquireWindowKernelSlot(static_cast<uint8_t>(kernel), out_pin);
}
}  // namespace

optional<JitWindowStage> JitWindowStage::Acquire() noexcept {
  if (!JitInt64Kernels::Available() || IsJitProcessExiting()) {
    return std::nullopt;
  }
  return JitWindowStage(Tag{});
}

#else
optional<JitWindowStage> JitWindowStage::Acquire() noexcept {
  return std::nullopt;
}

#endif  // TINYLAMB_HAS_LLVM
void JitWindowStage::ComputeBoundaryMask(const uint8_t* keys,
                                         const uint32_t* order, size_t n,
                                         size_t stride, size_t cmp_width,
                                         uint64_t* out_mask) const noexcept {
  if (n == 0 || out_mask == nullptr) return;
#ifdef TINYLAMB_HAS_LLVM
  if (cmp_width == 0 || (keys != nullptr && stride >= cmp_width)) {
    CompiledModPtr pin;
    if (auto boundary = reinterpret_cast<DescVoidFn>(
            AcquireWindowKernel(Kernel::kBoundary, &pin))) {
      pin->RecordExecution(n);
      const WinBoundaryDesc desc{keys,        order,          U64(n),
                                 U64(stride), U64(cmp_width), out_mask};
      CallJit(boundary, &desc);
      return;
    }
  }
#endif
  if (n <= 64U) {
    array<uint8_t, 64> tmp{};
    ComputeIndexedKeyBoundaryMask(keys, order, n, stride, cmp_width,
                                  tmp.data());
    uint64_t w = 0;
    for (size_t i = 0; i < n; ++i) {
      if (tmp[i] != 0U) w |= (uint64_t{1} << i);
    }
    out_mask[0] = w;
    return;
  }
  const size_t nwords = (n + 63U) / 64U;
  if (cmp_width == 0) {
    out_mask[0] = 1ULL;
    std::fill_n(out_mask + 1, nwords - 1U, uint64_t{0});
    return;
  }
  auto ptr = [&](size_t i) noexcept {
    return keys + static_cast<size_t>(order != nullptr ? order[i] : i) * stride;
  };
  const uint8_t* prev = ptr(0);
  for (size_t wb = 0; wb < n; wb += 64U) {
    const size_t wlen = std::min<size_t>(64U, n - wb);
    uint64_t w = (wb == 0U) ? 1ULL : 0ULL;
    for (size_t b = (wb == 0U ? 1U : 0U); b < wlen; ++b) {
      const uint8_t* cur = ptr(wb + b);
      if (std::memcmp(prev, cur, cmp_width) != 0) w |= (uint64_t{1} << b);
      prev = cur;
    }
    out_mask[wb >> 6U] = w;
  }
}

void JitWindowStage::EvalRank(WindowRankMode mode, const uint32_t* order,
                              const uint64_t* part_mask,
                              const uint64_t* peer_mask, size_t lo, size_t hi,
                              bool first_preinit, WindowRankState* state,
                              int64_t* out_ints) const noexcept {
  if (lo >= hi || order == nullptr || state == nullptr || out_ints == nullptr) {
    return;
  }
#ifdef TINYLAMB_HAS_LLVM
  CompiledModPtr pin;
  if (auto rank = reinterpret_cast<DescStateVoidFn>(
          AcquireWindowKernel(Kernel::kRank, &pin))) {
    pin->RecordExecution(hi - lo);
    const uint64_t mf =
        U64(mode) | (first_preinit ? uint64_t{256} : uint64_t{0});
    const WinRankDesc desc{order,   part_mask, peer_mask, U64(lo),
                           U64(hi), mf,        out_ints};
    CallJit(rank, &desc, static_cast<void*>(state));
    return;
  }
#endif
  if (lo == 0U && hi <= 64U) {
    bool small_ord = true;
    for (size_t i = 0; i < hi; ++i) small_ord &= (order[i] < 64U);
    if (small_ord) {
      array<uint8_t, 64> tp{}, tpe{}, tn{};
      for (size_t i = 0; i < hi; ++i) {
        tp[i] = BitmapBit(part_mask, i) ? 1U : 0U;
        tpe[i] = BitmapBit(peer_mask, i) ? 1U : 0U;
      }
      EvalWindowRankTierC0(mode, order,
                           part_mask != nullptr ? tp.data() : nullptr,
                           peer_mask != nullptr ? tpe.data() : nullptr, lo, hi,
                           first_preinit, state, out_ints, tn.data());
      return;
    }
  }
  uint64_t base = state->base;
  uint64_t head = state->head;
  uint64_t dense = state->dense;
  for (size_t i = lo; i < hi; ++i) {
    const bool fresh = !(first_preinit && i == lo);
    const bool is_part = fresh && BitmapBit(part_mask, i);
    const bool is_peer = fresh && BitmapBit(peer_mask, i);
    if (is_part) {
      base = i;
      head = i;
      dense = 1;
    } else if (is_peer) {
      head = i;
      ++dense;
    }
    const uint64_t val = mode == WindowRankMode::kRowNumber ? (i - base + 1U)
                         : mode == WindowRankMode::kRank    ? (head - base + 1U)
                         : mode == WindowRankMode::kDenseRank
                             ? dense
                             : state->whole_val;
    out_ints[order[i]] = static_cast<int64_t>(val);
  }
  state->base = base;
  state->head = head;
  state->dense = dense;
}

void JitWindowStage::EvalNav(const uint8_t* const* row_ptrs,
                             const uint32_t* order, size_t col_off,
                             size_t null_bit_idx, size_t base, size_t part_end,
                             size_t lo, size_t hi, size_t nav_offset,
                             bool is_lag, uint64_t default_bits,
                             bool default_null, uint64_t* out_bits,
                             uint64_t* out_nulls) const noexcept {
  if (lo >= hi || row_ptrs == nullptr || order == nullptr ||
      out_bits == nullptr || out_nulls == nullptr) {
    return;
  }
#ifdef TINYLAMB_HAS_LLVM
  CompiledModPtr pin;
  if (auto nav = reinterpret_cast<DescVoidFn>(
          AcquireWindowKernel(Kernel::kNav, &pin))) {
    pin->RecordExecution(hi - lo);
    const uint64_t fl = (is_lag ? uint64_t{1} : uint64_t{0}) |
                        (default_null ? uint64_t{2} : uint64_t{0});
    const WinNavDesc desc{
        row_ptrs,      order,    U64(col_off), U64(null_bit_idx), U64(base),
        U64(part_end), U64(lo),  U64(hi),      U64(nav_offset),   fl,
        default_bits,  out_bits, out_nulls};
    CallJit(nav, &desc);
    return;
  }
#endif
  if (lo == 0U && hi <= 64U) {
    bool small_ord = true;
    for (size_t i = 0; i < hi; ++i) small_ord &= (order[i] < 64U);
    if (small_ord) {
      array<uint8_t, 64> tn{};
      EvalWindowNavTierC0(row_ptrs, order, col_off, null_bit_idx, base,
                          part_end, lo, hi, nav_offset, is_lag, default_bits,
                          default_null, out_bits, tn.data());
      uint64_t w = 0;
      for (size_t i = 0; i < hi; ++i) {
        if (tn[order[i]] != 0U) w |= (uint64_t{1} << i);
      }
      out_nulls[0] = w;
      return;
    }
  }
  const size_t nbyte = null_bit_idx >> 3U;
  const uint8_t nmask = static_cast<uint8_t>(1U << (null_bit_idx & 7U));
  const size_t count = hi - lo;
  for (size_t wb = 0; wb < count; wb += 64U) {
    const size_t wlen = std::min<size_t>(64U, count - wb);
    uint64_t w = 0;
    for (size_t b = 0; b < wlen; ++b) {
      const size_t i = lo + wb + b;
      const bool in_def =
          is_lag ? (i - base < nav_offset) : (part_end - i <= nav_offset);
      uint64_t bits = 0;
      bool nl = false;
      if (in_def) {
        nl = default_null;
        bits = nl ? 0ULL : default_bits;
      } else {
        const size_t si = is_lag ? (i - nav_offset) : (i + nav_offset);
        const uint8_t* rp = row_ptrs[order[si]];
        nl = (rp[nbyte] & nmask) != 0U;
        if (!nl) std::memcpy(&bits, rp + col_off, sizeof(bits));
      }
      out_bits[order[i]] = bits;
      if (nl) w |= (uint64_t{1} << b);
    }
    out_nulls[wb >> 6U] = w;
  }
}

bool JitWindowStage::EvalFixedRowsInvertible(
    WindowFixedRowsKind kind, const uint64_t* vals, const uint64_t* nulls,
    const uint32_t* order_p, size_t m, int64_t start_delta, int64_t end_delta,
    size_t rel_lo, size_t rel_hi, WindowFixedRowsState* state,
    uint64_t* out_bits, uint64_t* out_nulls) const noexcept {
  if (rel_lo >= rel_hi || state == nullptr || out_bits == nullptr ||
      out_nulls == nullptr || m > UINT32_MAX ||
      (kind != WindowFixedRowsKind::kCountCol && vals == nullptr)) {
    return true;
  }
  const int64_t lim = static_cast<int64_t>(m) + 1;
  const int64_t sd = std::clamp(start_delta, -lim, lim);
  const int64_t ed = std::clamp(end_delta, -lim, lim);
  if (ed < sd) {
    // Degenerate empty frame (`start_delta > end_delta`): every row yields 0
    // for COUNT or NULL for SUM/AVG.
    const bool reads_val = kind != WindowFixedRowsKind::kCountCol;
    const size_t count = rel_hi - rel_lo;
    for (size_t i = 0; i < count; ++i) {
      const size_t rel = rel_lo + i;
      out_bits[order_p != nullptr ? order_p[rel] : rel] = 0;
    }
    const size_t nwords = (count + 63U) / 64U;
    if (!reads_val) {
      std::fill_n(out_nulls, nwords, uint64_t{0});
    } else {
      for (size_t w = 0; w < nwords; ++w) {
        const size_t rem = count - w * 64U;
        out_nulls[w] = rem >= 64U ? ~uint64_t{0} : ((uint64_t{1} << rem) - 1U);
      }
    }
    const size_t last_wlo =
        ClampIndex64(static_cast<int64_t>(rel_hi - 1U) + sd, m);
    state->win_lo = last_wlo;
    state->win_hi = last_wlo;
    state->cnt = 0;
    state->sum_lo = 0;
    state->sum_hi = 0;
    return true;
  }
#ifdef TINYLAMB_HAS_LLVM
  if (U64(kind) <= 2ULL) {
    CompiledModPtr pin;
    if (auto fixed_rows = reinterpret_cast<DescRetFn>(AcquireWindowKernelSlot(
            WinRowsSlot(kind, nulls != nullptr), &pin))) {
      pin->RecordExecution(rel_hi - rel_lo);
      const WinFixedRowsDesc desc{
          vals,
          nulls,
          order_p != nullptr ? order_p + rel_lo : nullptr,
          order_p != nullptr ? out_bits : out_bits + rel_lo,
          out_nulls,
          state,
          U64(m),
          U64(rel_hi - rel_lo),
          static_cast<int64_t>(rel_lo) + sd,
          (ed + 1) - sd,
      };
      return CallJit(fixed_rows, &desc) != 0ULL;
    }
  }
#endif
  const bool reads_val = kind != WindowFixedRowsKind::kCountCol;
  auto valid_at = [&](size_t idx) noexcept {
    return nulls == nullptr ||
           ((nulls[idx >> 6U] >> (idx & 63U)) & 1ULL) == 0ULL;
  };
  auto clamp_m = [&](int64_t x) noexcept { return ClampIndex64(x, m); };
  size_t cur_lo = static_cast<size_t>(state->win_lo);
  size_t cur_hi = static_cast<size_t>(state->win_hi);
  int64_t cnt = state->cnt;
  platform::Int128 sum = static_cast<platform::Int128>(
      static_cast<platform::UInt128>(state->sum_lo) |
      (static_cast<platform::UInt128>(state->sum_hi) << 64U));
  const size_t count = rel_hi - rel_lo;
  for (size_t wb = 0; wb < count; wb += 64U) {
    const size_t wlen = std::min<size_t>(64U, count - wb);
    uint64_t nword = 0;
    for (size_t b = 0; b < wlen; ++b) {
      const size_t rel = rel_lo + wb + b;
      const size_t wlo = clamp_m(static_cast<int64_t>(rel) + sd);
      const size_t whi = clamp_m(static_cast<int64_t>(rel) + ed + 1);
      uint64_t bits = 0;
      bool nl = reads_val;
      if (wlo < whi) {
        if (cur_hi < wlo) {
          cur_lo = cur_hi = wlo;
          cnt = 0;
          sum = 0;
        }
        while (cur_hi < whi) {
          if (valid_at(cur_hi)) {
            ++cnt;
            if (reads_val) sum += static_cast<int64_t>(vals[cur_hi]);
          }
          ++cur_hi;
        }
        while (cur_lo < wlo) {
          if (valid_at(cur_lo)) {
            --cnt;
            if (reads_val) sum -= static_cast<int64_t>(vals[cur_lo]);
          }
          ++cur_lo;
        }
        nl = reads_val && cnt == 0;
        if (!reads_val) {
          bits = U64(cnt);
        } else if (!nl) {
          if (kind == WindowFixedRowsKind::kSumInt) {
            if (sum < INT64_MIN || sum > INT64_MAX) return false;
            bits = U64(static_cast<int64_t>(sum));
          } else {
            if (sum < -(int64_t{1} << 53) || sum > (int64_t{1} << 53)) {
              return false;
            }
            bits = std::bit_cast<uint64_t>(
                static_cast<double>(static_cast<int64_t>(sum)) /
                static_cast<double>(cnt));
          }
        }
      }
      out_bits[order_p != nullptr ? order_p[rel] : rel] = bits;
      if (nl) nword |= (uint64_t{1} << b);
    }
    out_nulls[wb >> 6U] = nword;
  }
  state->win_lo = cur_lo;
  state->win_hi = cur_hi;
  state->cnt = cnt;
  const auto usum = static_cast<platform::UInt128>(sum);
  state->sum_lo = U64(usum);
  state->sum_hi = U64(usum >> 64U);
  return true;
}

namespace {
template <typename State, typename Ops>
bool EvalWindowScanCommon(uint8_t slot_base, uint64_t mode_extra,
                          WindowFrameMode frame, const uint64_t* vals,
                          const uint64_t* nulls, const uint32_t* order_p,
                          const uint64_t* peer_mask, size_t peer_base, size_t m,
                          int64_t start_delta, int64_t end_delta, size_t rel_lo,
                          size_t rel_hi, WindowRingSlot* front,
                          WindowRingSlot* back, State* state,
                          uint64_t* out_bits, uint64_t* out_nulls,
                          bool* out_oom, Ops&& ops) noexcept {
  SetOpt(out_oom, false);
  if (rel_lo >= rel_hi || vals == nullptr || state == nullptr ||
      m > UINT32_MAX) {
    return true;
  }
  if ((frame != WindowFrameMode::kWholePartition &&
       (out_bits == nullptr || out_nulls == nullptr)) ||
      (out_bits != nullptr && out_nulls == nullptr) ||
      (frame == WindowFrameMode::kRowsBounded &&
       (front == nullptr || back == nullptr)) ||
      !ops.precheck(frame, state)) {
    return false;
  }
  const int64_t lim = static_cast<int64_t>(m) + 1;
  const int64_t sd = std::clamp(start_delta, -lim, lim);
  const int64_t ed = std::clamp(end_delta, -lim, lim);
  const WindowFrameMode eff =
      (frame == WindowFrameMode::kRangeUnbounded && peer_mask == nullptr)
          ? WindowFrameMode::kWholePartition
          : frame;
#ifdef TINYLAMB_HAS_LLVM
  CompiledModPtr pin;
  if (auto scan = reinterpret_cast<DescStateRetFn>(AcquireWindowKernelSlot(
          static_cast<uint8_t>(slot_base + static_cast<uint8_t>(eff)), &pin))) {
    pin->RecordExecution(rel_hi - rel_lo);
    const WinScanDesc desc{vals,      nulls,       order_p,
                           peer_mask, front,       back,
                           out_bits,  out_nulls,   U64(peer_base),
                           U64(m),    U64(rel_lo), U64(rel_hi),
                           sd,        ed,          U64(eff) | mode_extra};
    const uint64_t rc = CallJit(scan, &desc, static_cast<void*>(state));
    if (rc == UINT64_MAX && out_oom != nullptr) {
      *out_oom = true;
      return false;
    }
    return rc != 0ULL && rc != UINT64_MAX;
  }
#else
  (void)slot_base;
  (void)mode_extra;
#endif
  auto clamp_m = [&](int64_t x) noexcept { return ClampIndex64(x, m); };
  auto write_row = [&](size_t rel, uint64_t b) noexcept {
    out_bits[order_p != nullptr ? order_p[rel] : rel] = b;
  };
  const size_t count = rel_hi - rel_lo;
  if (eff == WindowFrameMode::kWholePartition) {
    if (peer_mask != nullptr) {
      if (out_bits == nullptr) return false;
      if (!ops.allow_bounded()) return false;
      size_t part_hi = rel_lo;
      uint64_t cb = 0;
      bool cn = true;
      for (size_t wb = 0; wb < count; wb += 64U) {
        const size_t wlen = std::min<size_t>(64U, count - wb);
        uint64_t nw = 0;
        for (size_t b = 0; b < wlen; ++b) {
          const size_t rel = rel_lo + wb + b;
          if (rel == part_hi) {
            uint64_t av = 0, ac = 0;
            size_t p = rel;
            while (true) {
              uint64_t ev = 0, ec = 0;
              if (!ops.read_el(p, &ev, &ec)) return false;
              if (!ops.merge(av, ac, ev, ec, &av, &ac)) return false;
              ++p;
              if (p >= rel_hi || BitmapBit(peer_mask, peer_base + p)) break;
            }
            part_hi = p;
            cb = ops.fin_bounded(av, ac);
            cn = (ac == 0);
          }
          write_row(rel, cb);
          if (cn) nw |= (uint64_t{1} << b);
        }
        out_nulls[wb >> 6U] = nw;
      }
      return true;
    }
    if (state->win_hi < rel_hi) {
      for (size_t i = std::max(rel_lo, static_cast<size_t>(state->win_hi));
           i < rel_hi; ++i) {
        if (!ops.absorb(i)) return false;
      }
      state->win_hi = rel_hi;
    }
    ops.save_prefix(state);
    if (out_bits != nullptr) {
      const auto [fb, nl] = ops.fin_prefix();
      for (size_t wb = 0; wb < count; wb += 64U) {
        const size_t wlen = std::min<size_t>(64U, count - wb);
        for (size_t b = 0; b < wlen; ++b) write_row(rel_lo + wb + b, fb);
        out_nulls[wb >> 6U] =
            nl ? (wlen == 64U ? ~uint64_t{0} : ((uint64_t{1} << wlen) - 1ULL))
               : 0ULL;
      }
    }
    return true;
  }
  if (eff == WindowFrameMode::kRowsUnbounded ||
      eff == WindowFrameMode::kRangeUnbounded) {
    size_t peer_hi = rel_lo;
    uint64_t cb = 0;
    bool cn = true;
    for (size_t wb = 0; wb < count; wb += 64U) {
      const size_t wlen = std::min<size_t>(64U, count - wb);
      uint64_t nw = 0;
      for (size_t b = 0; b < wlen; ++b) {
        const size_t rel = rel_lo + wb + b;
        if (eff == WindowFrameMode::kRowsUnbounded) {
          if (!ops.absorb(rel)) return false;
          std::tie(cb, cn) = ops.fin_prefix();
        } else if (rel == peer_hi) {
          if (!ops.absorb(rel)) return false;
          size_t p = rel + 1U;
          while (p < rel_hi && !BitmapBit(peer_mask, peer_base + p)) {
            if (!ops.absorb(p)) return false;
            ++p;
          }
          peer_hi = p;
          std::tie(cb, cn) = ops.fin_prefix();
        }
        write_row(rel, cb);
        if (cn) nw |= (uint64_t{1} << b);
      }
      out_nulls[wb >> 6U] = nw;
    }
    state->win_hi = rel_hi;
    ops.save_prefix(state);
    return true;
  }
  if (!ops.allow_bounded()) return false;
  size_t clo = static_cast<size_t>(state->win_lo);
  size_t chi = static_cast<size_t>(state->win_hi);
  size_t fl = static_cast<size_t>(state->front_len);
  size_t bl = static_cast<size_t>(state->back_len);
  uint64_t bv = 0, bc = 0;
  ops.load_back(state, &bv, &bc);
  for (size_t wb = 0; wb < count; wb += 64U) {
    const size_t wlen = std::min<size_t>(64U, count - wb);
    uint64_t nw = 0;
    for (size_t b = 0; b < wlen; ++b) {
      const size_t rel = rel_lo + wb + b;
      const size_t wlo = clamp_m(static_cast<int64_t>(rel) + sd);
      const size_t whi = clamp_m(static_cast<int64_t>(rel) + ed + 1);
      if (wlo >= whi) {
        write_row(rel, 0ULL);
        nw |= (uint64_t{1} << b);
        continue;
      }
      if (chi < wlo) {
        fl = bl = 0;
        bv = bc = 0;
        clo = chi = wlo;
      }
      while (chi < whi) {
        uint64_t ev = 0, ec = 0;
        if (!ops.read_el(chi, &ev, &ec)) return false;
        back[bl++] = {static_cast<int64_t>(ev), ec};
        if (!ops.merge(bv, bc, ev, ec, &bv, &bc)) return false;
        ++chi;
      }
      while (clo < wlo) {
        if (fl == 0) {
          while (bl > 0) {
            const WindowRingSlot cur = back[--bl];
            uint64_t sv = U64(cur.val);
            uint64_t sc = cur.nn;
            if (fl > 0 && !ops.merge(sv, sc, U64(front[fl - 1U].val),
                                     front[fl - 1U].nn, &sv, &sc)) {
              return false;
            }
            front[fl++] = {static_cast<int64_t>(sv), sc};
          }
          bv = bc = 0;
        }
        --fl;
        ++clo;
      }
      uint64_t qv = bv, qc = bc;
      if (fl > 0 && !ops.merge(U64(front[fl - 1U].val), front[fl - 1U].nn, bv,
                               bc, &qv, &qc)) {
        return false;
      }
      write_row(rel, ops.fin_bounded(qv, qc));
      if (qc == 0) nw |= (uint64_t{1} << b);
    }
    out_nulls[wb >> 6U] = nw;
  }
  state->win_lo = clo;
  state->win_hi = chi;
  state->front_len = fl;
  state->back_len = bl;
  ops.save_back(state, bv, bc);
  return true;
}
}  // namespace

bool JitWindowStage::EvalDoubleScan(
    WindowFrameMode frame, bool is_avg, const uint64_t* vals,
    const uint64_t* nulls, const uint32_t* order_p, const uint64_t* peer_mask,
    size_t peer_base, size_t m, int64_t start_delta, int64_t end_delta,
    size_t rel_lo, size_t rel_hi, WindowRingSlot* front, WindowRingSlot* back,
    WindowDoubleState* state, uint64_t* out_bits, uint64_t* out_nulls,
    bool* out_oom) const noexcept {
  auto* exact = state ? static_cast<ExactF64Sum*>(state->exact_sum) : nullptr;
  bool allow_ts = false, is_exact = false;
  uint64_t cnt = state ? state->cnt : 0;
  uint64_t sum_bits = state ? state->sum_bits : 0;
  auto fin = [&](uint64_t sb, uint64_t c, bool ex) noexcept -> uint64_t {
    if (c == 0) return 0ULL;
    const double s = ex ? exact->Round() : std::bit_cast<double>(sb);
    return std::bit_cast<uint64_t>(is_avg ? (s / static_cast<double>(c)) : s);
  };
  auto try_add_exact = [&](uint64_t bits) noexcept {
    if (ExactF64Sum::TryAddBits(exact, bits, 1)) return true;
    SetOpt(out_oom, true);
    return false;
  };
  struct Ops {
    decltype(exact)& ex;
    bool &allow, &is_ex;
    bool is_multi_part;
    uint64_t &cnt, &sb;
    const uint64_t *vals, *nulls;
    decltype(fin) fin_fn;
    decltype(try_add_exact) add_ex;
    bool precheck(WindowFrameMode fr, WindowDoubleState* st) const noexcept {
      if (fr != WindowFrameMode::kRowsBounded && !is_multi_part &&
          st->exact_sum == nullptr) {
        return false;
      }
      if (!ExactF64Sum::CanUseTwoSum()) st->flags &= ~uint64_t{1};
      allow = (st->flags & 1ULL) != 0ULL;
      is_ex = (st->flags & 2ULL) != 0ULL;
      return true;
    }
    bool absorb(size_t idx) const noexcept {
      if (BitmapBit(nulls, idx)) return true;
      const uint64_t xb = vals[idx];
      if (is_ex) {
        if (!add_ex(xb)) return false;
        ++cnt;
        return true;
      }
      const double x = std::bit_cast<double>(xb);
      double nb = 0.0;
      if (allow && (cnt == 0 ? std::isfinite(x)
                             : ExactF64Sum::TryInlineAdd(
                                   std::bit_cast<double>(sb), x, &nb))) {
        sb = cnt == 0 ? xb : std::bit_cast<uint64_t>(nb);
        ++cnt;
        return true;
      }
      if ((cnt > 0 && !add_ex(sb)) || !add_ex(xb)) return false;
      sb = 0;
      is_ex = true;
      ++cnt;
      return true;
    }
    pair<uint64_t, bool> fin_prefix() const noexcept {
      return {fin_fn(sb, cnt, is_ex), cnt == 0};
    }
    void save_prefix(WindowDoubleState* st) const noexcept {
      st->cnt = cnt;
      st->sum_bits = sb;
      st->flags = (st->flags & ~uint64_t{2}) | (is_ex ? 2ULL : 0ULL);
    }
    bool allow_bounded() const noexcept { return allow; }
    void load_back(const WindowDoubleState* st, uint64_t* bv,
                   uint64_t* bc) const noexcept {
      *bv = st->back_sum_bits;
      *bc = st->back_cnt;
    }
    void save_back(WindowDoubleState* st, uint64_t bv,
                   uint64_t bc) const noexcept {
      st->back_sum_bits = bv;
      st->back_cnt = bc;
    }
    bool read_el(size_t idx, uint64_t* ev, uint64_t* ec) const noexcept {
      *ec = BitmapBit(nulls, idx) ? 0ULL : 1ULL;
      *ev = *ec ? vals[idx] : 0ULL;
      return !(*ec && !std::isfinite(std::bit_cast<double>(*ev)));
    }
    bool merge(uint64_t av, uint64_t ac, uint64_t bv, uint64_t bc, uint64_t* ov,
               uint64_t* oc) const noexcept {
      if (ac == 0 || bc == 0) {
        *ov = ac == 0 ? bv : av;
        *oc = ac == 0 ? bc : ac;
        return true;
      }
      double nb = 0.0;
      if (!ExactF64Sum::TryInlineAdd(std::bit_cast<double>(av),
                                     std::bit_cast<double>(bv), &nb)) {
        return false;
      }
      *ov = std::bit_cast<uint64_t>(nb);
      *oc = ac + bc;
      return true;
    }
    uint64_t fin_bounded(uint64_t qv, uint64_t qc) const noexcept {
      return fin_fn(qv, qc, false);
    }
  };
  return EvalWindowScanCommon(
      4U, is_avg ? uint64_t{4} : uint64_t{0}, frame, vals, nulls, order_p,
      peer_mask, peer_base, m, start_delta, end_delta, rel_lo, rel_hi, front,
      back, state, out_bits, out_nulls, out_oom,
      Ops{exact, allow_ts, is_exact,
          frame == WindowFrameMode::kWholePartition && peer_mask != nullptr,
          cnt, sum_bits, vals, nulls, fin, try_add_exact});
}

bool JitWindowStage::EvalDabaExtremum(
    WindowExtremumKind kind, WindowFrameMode frame, const uint64_t* vals,
    const uint64_t* nulls, const uint32_t* order_p, const uint64_t* peer_mask,
    size_t peer_base, size_t m, int64_t start_delta, int64_t end_delta,
    size_t rel_lo, size_t rel_hi, WindowRingSlot* front, WindowRingSlot* back,
    WindowDabaState* state, uint64_t* out_bits,
    uint64_t* out_nulls) const noexcept {
  const bool is_dbl = static_cast<uint8_t>(kind) >= 2U;
  const bool is_max = (static_cast<uint8_t>(kind) & 1U) != 0U;
  uint64_t av = state ? state->ext_bits : 0;
  uint64_t ac = state ? state->has_val : 0;
  struct Ops {
    bool is_dbl, is_max;
    uint64_t &av, &ac;
    const uint64_t *vals, *nulls;
    bool precheck(WindowFrameMode, WindowDabaState*) const noexcept {
      return true;
    }
    bool read_el(size_t idx, uint64_t* ev, uint64_t* ec) const noexcept {
      if (BitmapBit(nulls, idx)) {
        *ev = *ec = 0;
        return true;
      }
      *ev = vals[idx];
      if (is_dbl && std::isnan(std::bit_cast<double>(*ev))) return false;
      *ec = 1;
      return true;
    }
    bool merge(uint64_t a, uint64_t an, uint64_t b, uint64_t bn, uint64_t* ov,
               uint64_t* oc) const noexcept {
      if (an == 0 || bn == 0) {
        *ov = an == 0 ? b : a;
        *oc = an == 0 ? bn : an;
        return true;
      }
      const bool take_b =
          is_dbl
              ? (is_max ? std::bit_cast<double>(b) > std::bit_cast<double>(a)
                        : std::bit_cast<double>(b) < std::bit_cast<double>(a))
              : (is_max ? static_cast<int64_t>(b) > static_cast<int64_t>(a)
                        : static_cast<int64_t>(b) < static_cast<int64_t>(a));
      *ov = take_b ? b : a;
      *oc = 1;
      return true;
    }
    bool absorb(size_t idx) const noexcept {
      uint64_t ev = 0, ec = 0;
      return read_el(idx, &ev, &ec) && merge(av, ac, ev, ec, &av, &ac);
    }
    pair<uint64_t, bool> fin_prefix() const noexcept {
      return {ac ? av : 0ULL, ac == 0};
    }
    void save_prefix(WindowDabaState* st) const noexcept {
      st->ext_bits = av;
      st->has_val = ac;
    }
    bool allow_bounded() const noexcept { return true; }
    void load_back(const WindowDabaState* st, uint64_t* bv,
                   uint64_t* bc) const noexcept {
      *bv = st->back_bits;
      *bc = st->has_back;
    }
    void save_back(WindowDabaState* st, uint64_t bv,
                   uint64_t bc) const noexcept {
      st->back_bits = bv;
      st->has_back = bc;
    }
    uint64_t fin_bounded(uint64_t qv, uint64_t qc) const noexcept {
      return qc ? qv : 0ULL;
    }
  };
  return EvalWindowScanCommon(
      8U, U64(kind) << 2U, frame, vals, nulls, order_p, peer_mask, peer_base, m,
      start_delta, end_delta, rel_lo, rel_hi, front, back, state, out_bits,
      out_nulls, nullptr, Ops{is_dbl, is_max, av, ac, vals, nulls});
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
