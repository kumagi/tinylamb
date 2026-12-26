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

#ifndef TINYLAMB_HAS_LLVM
optional<JitInt64Kernels> JitInt64Kernels::CompileSortStage(
    span<const JitSortKeySpec>) {
  return std::nullopt;
}
}  // namespace jit_detail

optional<JitInt64Kernels> JitInt64Kernels::LookupSortStage(
    span<const JitSortKeySpec>) {
  return std::nullopt;
}
#else
namespace {

string BuildSortColumnCacheKey(span<const JitSortKeySpec> keys,
                               jit_detail::JitCompileTier tier,
                               uint16_t prefer_w) {
  string key = "SC;t=" + Str(tier) +
               ";no=" + (jit_detail::IsJitOptDisabled() ? '1' : '0') +
               ";pw=" + static_cast<char>('0' + PreferWidthCacheTag(prefer_w)) +
               ";";
  key.reserve(keys.size() * 12U + 20U);
  for (const auto& k : keys) {
    key.append(Str(k.kind) + ":" + (k.ascending ? '1' : '0') +
               (k.nulls_first ? '1' : '0') + (k.nullable ? '1' : '0') + ":" +
               std::to_string(k.str_prefix_len) + ';');
  }
  return key;
}

string BuildSortCacheKey(span<const JitSortKeySpec> keys,
                         jit_detail::JitCompileTier tier, uint16_t prefer_w) {
  string key = "SK;t=" + Str(tier) +
               ";no=" + (jit_detail::IsJitOptDisabled() ? '1' : '0') +
               ";pw=" + static_cast<char>('0' + PreferWidthCacheTag(prefer_w)) +
               ";";
  key.reserve(keys.size() * 18U + 20U);
  for (const auto& k : keys) {
    key.append(Str(k.kind) + ":" + (k.ascending ? '1' : '0') +
               (k.nulls_first ? '1' : '0') + (k.nullable ? '1' : '0') + ":" +
               std::to_string(k.str_prefix_len) + ":" +
               std::to_string(k.null_bit_index) + ":" +
               std::to_string(k.row_byte_offset) + ';');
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

// Big-endian byte order of a host integer, for any lane width.
Val* EmitBigEndian(IrUnit& u, Val* v) {
  if (std::endian::native == std::endian::big ||
      v->getType()->getScalarSizeInBits() <= 8U) {
    return v;
  }
  return u.b.CreateCall(u.Intrinsic(Intr::bswap, {v->getType()}), {v});
}

// Order-preserving unsigned image of a 64-bit cell (scalar or `<W x i64>`):
// comparing images as unsigned integers follows the key's SQL order. NaN sorts
// first and -0.0 equals +0.0.
Val* EmitSortable64(IrUnit& u, JitSortKeyKind kind, Val* raw) {
  Val* sign = LaneC(raw, uint64_t{1} << 63U);
  if (kind == JitSortKeyKind::kUint64) return raw;
  if (kind != JitSortKeyKind::kDouble) return u.Xor(raw, sign);
  Val* zero = LaneC(raw, 0);
  Val* exp = LaneC(raw, 0x7ff0000000000000ULL);
  Val* is_nan =
      u.And(u.Eq(u.And(raw, exp), exp),
            u.Ne(u.And(raw, LaneC(raw, 0x000fffffffffffffULL)), zero));
  Val* bits = u.Sel(u.Eq(raw, sign), zero, raw);
  Val* flip = u.Sel(u.Slt(bits, zero), LaneC(raw, ~uint64_t{0}), sign);
  return u.Sel(is_nan, zero, u.Xor(bits, flip));
}
// `image`, or its complement for a descending key.
Val* EmitSortDirection(IrUnit& u, Val* image, Val* ascending) {
  return u.Sel(ascending, image, u.Not(image));
}

// The words of a fixed-width cell that compare in sequence.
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
Val* EmitSortWord(IrUnit& u, const SortWord& w, Val* cell) {
  Val* p = u.b.CreateInBoundsGEP(u.i8, cell, u.I64(w.offset));
  Val* v = u.Load(w.is_i32 ? u.i32 : u.i64, p, 1);
  return w.is_i32 ? v : EmitSortable64(u, w.order, v);
}

// Encoded key bytes leave through one sink: written big-endian to `dst` (when
// present and `write_cond` holds) and compared with the same bytes of `fence`.
// The comparison state is an i8: 0 equal so far, 1 less, 2 greater.
struct SortKeySink {
  IrUnit& u;
  LFn* fn;
  Val* dst;
  Val* write_cond;  // nullptr: always
  Val* fence;       // nullptr: no comparison

  Val* Put(Val* v, Val* off, Val* state) const {
    Val* store = write_cond != nullptr ? write_cond : BTrue(u);
    BB* write = u.BB(fn, "sk.st");
    BB* written = u.BB(fn, "sk.sc");
    CBr(u, store, write, written);
    SetIP(u, write);
    u.b.CreateAlignedStore(EmitBigEndian(u, v),
                           u.b.CreateInBoundsGEP(u.i8, dst, off),
                           llvm::Align(1));
    Br(u, written);
    SetIP(u, written);
    if (fence == nullptr) return state;
    Val* f = EmitBigEndian(
        u, u.Load(v->getType(), u.b.CreateInBoundsGEP(u.i8, fence, off), 1));
    Val* cmp =
        u.Sel(u.Ult(v, f), I8(u, 1), u.Sel(u.Ult(f, v), I8(u, 2), I8(u, 0)));
    return u.Sel(u.Eq(state, I8(u, 0)), cmp, state);
  }
};
struct SortKeyStepState {
  Val* state;   // see `SortKeySink`
  Val* row_tb;  // i8: this key was truncated, so equal encodings may differ
};
template <typename T, typename F>
SortKeyStepState EmitSortStepIf(IrUnit& u, LFn* fn, Val* cond, const char* tag,
                                T&& then_fn, F&& else_fn) {
  if (const auto* c = llvm::dyn_cast<llvm::ConstantInt>(cond))
    return c->isOne() ? then_fn() : else_fn();
  BB* tb = u.BB(fn, string(tag) + ".t");
  BB* fb = u.BB(fn, string(tag) + ".f");
  BB* done = u.BB(fn, string(tag) + ".m");
  CBr(u, cond, tb, fb);
  SetIP(u, tb);
  const SortKeyStepState t = then_fn();
  BB* t_end = u.b.GetInsertBlock();
  Br(u, done);
  SetIP(u, fb);
  const SortKeyStepState f = else_fn();
  BB* f_end = u.b.GetInsertBlock();
  Br(u, done);
  SetIP(u, done);
  return {u.Phi2(u.i8, t.state, t_end, f.state, f_end),
          u.Phi2(u.i8, t.row_tb, t_end, f.row_tb, f_end)};
}

// One key's encoding parameters: constants when the keys are unrolled, loads
// from the key table when one body serves every key.
struct SortKeyIr {
  std::optional<JitSortKeyKind> fixed_kind;
  Val *index, *kind, *ascending, *nulls_first, *nullable;
  Val *payload, *stride, *null_bit, *row_off, *key_off;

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
  template <typename Get>
  static SortKeyIr From(IrUnit& u, std::optional<JitSortKeyKind> kind, Val* k,
                        Get&& get) {
    auto flag = [&](size_t i) { return u.Ne(get(i), u.I64(0)); };
    return {kind,   k,      get(0), flag(1), flag(2), flag(3),
            get(4), get(5), get(6), get(7),  get(8)};
  }
};

// Encodes `key` (never reading `cell` when `is_null`) through `sink`.
SortKeyStepState EmitSortKey(const SortKeySink& sink, const SortKeyIr& key,
                             Val* cell, Val* is_null, SortKeyStepState st,
                             bool track_tb) {
  using enum JitSortKeyKind;
  static_assert(offsetof(StringSlice, length) == 0 &&
                offsetof(StringSlice, prefix) == 4 &&
                offsetof(StringSlice, tail) == 8 && sizeof(StringSlice) == 16);
  IrUnit& u = sink.u;
  LFn* fn = sink.fn;
  const auto* fixed_payload = llvm::dyn_cast<llvm::ConstantInt>(key.payload);
  auto is_kind = [&](JitSortKeyKind k) {
    return u.Eq(key.kind, u.I64(static_cast<uint64_t>(k)));
  };
  Val* is_var = u.Or(is_kind(kVarChar), is_kind(kBytes));
  st = EmitSortStepIf(
      u, fn, key.nullable, "sk.tag",
      [&]() -> SortKeyStepState {
        Val* tag = u.Sel(is_null, u.Sel(key.nulls_first, I8(u, 0), I8(u, 2)),
                         I8(u, 1));
        return {sink.Put(tag, key.key_off, st.state), st.row_tb};
      },
      [&] { return st; });
  Val* off = u.Add(key.key_off, u.Z64(key.nullable));
  auto bytes = [&](const char* tag, SortKeyStepState init, auto&& step) {
    const auto res = u.ForLoop(
        fn, u.I64(0), key.payload, u.I64(1), {init.state, init.row_tb}, nullptr,
        tag,
        [&](Val* b, const auto& s) -> vector<Val*> {
          const SortKeyStepState n = step(b, SortKeyStepState{s[0], s[1]});
          return {n.state, n.row_tb};
        },
        /*nuw_step=*/true);
    return SortKeyStepState{res[0], res[1]};
  };
  auto put_null = [&]() -> SortKeyStepState {
    Val* pad =
        u.Sel(u.And(is_var, u.Not(key.ascending)), I8(u, 0xff), I8(u, 0));
    if (fixed_payload == nullptr) {
      return bytes("sk.np", st, [&](Val* b, SortKeyStepState s) {
        return SortKeyStepState{sink.Put(pad, u.Add(off, b), s.state),
                                s.row_tb};
      });
    }
    SortKeyStepState s = st;
    const uint64_t n = fixed_payload->getZExtValue();
    for (uint64_t pos = 0; pos < n;) {
      const uint64_t w = std::min<uint64_t>(8U, std::bit_floor(n - pos));
      s.state = sink.Put(
          u.b.CreateSExt(pad, u.b.getIntNTy(static_cast<unsigned>(w * 8U))),
          u.Add(off, u.I64(pos)), s.state);
      pos += w;
    }
    return s;
  };
  auto put_words = [&](JitSortKeyKind kind) -> SortKeyStepState {
    SortKeyStepState s = st;
    for (const SortWord& w : SortWordsOf(kind)) {
      s.state = sink.Put(
          EmitSortDirection(u, EmitSortWord(u, w, cell), key.ascending),
          u.Add(off, u.I64(w.offset)), s.state);
    }
    return s;
  };
  auto put_string = [&]() -> SortKeyStepState {
    Val* len = u.Z64(u.Load(u.i32, cell, 1));
    SortKeyStepState s = st;
    if (track_tb) s.row_tb = u.Or(s.row_tb, u.Z8(u.Ult(key.payload, len)));
    if (fixed_payload != nullptr && fixed_payload->isZero()) return s;
    Val* data = u.IfElse(
        u.Ule(len, u.I64(StringSlice::kInlineLimit)), "sk.sp",
        [&]() -> Val* { return u.b.CreateInBoundsGEP(u.i8, cell, u.I64(4)); },
        [&]() -> Val* {
          return u.Load(u.ptr, u.b.CreateInBoundsGEP(u.i8, cell, u.I64(8)), 1);
        });
    // Bytes [0, 12) are readable for inline (zero-padded) and heap strings
    // alike.
    const bool readable =
        fixed_payload != nullptr &&
        fixed_payload->getZExtValue() <= StringSlice::kInlineLimit;
    // A byte loop avoids unrolling nested compare/tie-break diamonds.
    return bytes("sk.sl", s, [&](Val* b, SortKeyStepState n) {
      auto load = [&]() -> Val* {
        return u.Load(u.i8, u.b.CreateInBoundsGEP(u.i8, data, b), 1);
      };
      Val* in_range = u.Ult(b, len);
      Val* ch = readable ? load()
                         : u.IfElse(in_range, "sk.sb", load,
                                    [&]() -> Val* { return I8(u, 0); });
      if (track_tb) {
        // An embedded NUL is indistinguishable from the padding.
        n.row_tb = u.Or(n.row_tb, u.Z8(u.And(in_range, u.Eq(ch, I8(u, 0)))));
      }
      n.state = sink.Put(EmitSortDirection(u, ch, key.ascending), u.Add(off, b),
                         n.state);
      return n;
    });
  };
  auto put_value = [&](JitSortKeyKind kind) {
    return kind == kVarChar || kind == kBytes ? put_string() : put_words(kind);
  };
  if (key.fixed_kind == kNull) return st;
  return EmitSortStepIf(
      u, fn, is_null, "sk.v", put_null, [&]() -> SortKeyStepState {
        if (key.fixed_kind) return put_value(*key.fixed_kind);
        // One arm per distinct encoding.
        static constexpr array<JitSortKeyKind, 11> kKinds{
            kInt64,    kDate,      kTime,     kDec64,   kUint64, kDouble,
            kDatetime, kTimestamp, kInterval, kVarChar, kBytes};
        static constexpr array<size_t, 6> kArmEnd{4, 5, 6, 8, 9, 11};
        BB* done = u.BB(fn, "sk.swd");
        auto* state = llvm::PHINode::Create(u.i8, 8, "sk.sst", done);
        auto* tb = llvm::PHINode::Create(u.i8, 8, "sk.stb", done);
        auto* sw = u.b.CreateSwitch(key.kind, done, kKinds.size());
        state->addIncoming(st.state, u.b.GetInsertBlock());
        tb->addIncoming(st.row_tb, u.b.GetInsertBlock());
        size_t k = 0;
        for (const size_t end : kArmEnd) {
          BB* arm = u.BB(fn, "sk.arm");
          SetIP(u, arm);
          const JitSortKeyKind kind = kKinds[k];
          for (; k < end; ++k)
            sw->addCase(u.b.getInt64(static_cast<uint64_t>(kKinds[k])), arm);
          const SortKeyStepState s = put_value(kind);
          state->addIncoming(s.state, u.b.GetInsertBlock());
          tb->addIncoming(s.row_tb, u.b.GetInsertBlock());
          Br(u, done);
        }
        SetIP(u, done);
        return {state, tb};
      });
}

bool IsSimdFixed8SortKey(const JitSortKeySpec& spec) noexcept {
  return !spec.nullable && SortWordsOf(spec.kind).size() == 1U;
}
}  // namespace

namespace jit_detail {
bool CodegenBuilder::EmitSortStage(
    span<const JitSortKeySpec> keys, const SortKeyLayout& layout,
    JitInt64Kernels::Impl::SortStageVariant variant,
    jit_detail::JitCompileTier tier) {
  using enum JitInt64Kernels::Impl::SortStageVariant;
  using Desc = JitInt64Kernels::Impl::SortColDesc;
  if (!layout.Valid() || keys.size() != layout.key_count) return false;
  if (variant == kCmpRows) return EmitSortCompareRows(keys);
  const bool from_rows = variant == kNormRows;
  const bool fencing = variant == kFenceCols;
  auto* null_ptr = llvm::ConstantPointerNull::get(u.b.getPtrTy());

  // Up to 2 keys unroll into the row body; 3+ share one out-of-line body over
  // a constant key table (matching `columns_of`'s 2-key hoist cap).
  const bool table_driven = keys.size() >= 3U;
  llvm::GlobalVariable* table = nullptr;
  if (table_driven) {
    std::vector<llvm::Constant*> rows;
    for (size_t k = 0; k < keys.size(); ++k) {
      const auto enc = SortKeyIr::Encode(keys[k], layout.offsets[k]);
      rows.push_back(llvm::ConstantDataArray::get(*u.ctx, enc));
    }
    auto* ty = llvm::ArrayType::get(rows[0]->getType(), rows.size());
    table = new llvm::GlobalVariable(
        *u.mod, ty, /*isConstant=*/true, llvm::GlobalValue::PrivateLinkage,
        llvm::ConstantArray::get(ty, rows), "tinylamb_sort_keys");
    table->setUnnamedAddr(llvm::GlobalValue::UnnamedAddr::Global);
  }
  auto fixed_key = [&](size_t k) {
    const auto enc = SortKeyIr::Encode(keys[k], layout.offsets[k]);
    return SortKeyIr::From(u, keys[k].kind, u.I64(k),
                           [&](size_t i) -> Val* { return u.I64(enc[i]); });
  };
  auto table_key = [&](Val* k) {
    Val* row = u.b.CreateInBoundsGEP(u.i32, table,
                                     u.Mul(k, u.I64(SortKeyIr::kFields)));
    return SortKeyIr::From(u, std::nullopt, k, [&](size_t i) -> Val* {
      return u.Z64(u.LoadAt(u.i32, row, u.I64(i), alignof(uint32_t), true));
    });
  };

  // Where one function's cells come from: a row pointer, or `desc`'s columns.
  // At most two keys keep their column pointers in registers.
  struct Source {
    Val* row{nullptr};
    Val *desc{nullptr}, *val_arr{nullptr}, *null_arr{nullptr};
    Val *const_mask{nullptr}, *const_null_mask{nullptr};
    vector<Val*> vals{}, nulls{};
  };
  auto columns_of = [&](Val* desc) {
    Source src{.desc = desc};
    src.val_arr = DescField(desc, &Desc::col_vals);
    src.null_arr = DescField(desc, &Desc::col_nulls);
    src.const_mask = DescField(desc, &Desc::const_mask);
    src.const_null_mask = DescField(desc, &Desc::const_null_mask);
    if (keys.size() > 2U) return src;
    for (size_t k = 0; k < keys.size(); ++k) {
      src.vals.push_back(u.LoadAt(u.ptr, src.val_arr, u.I64(k), 8));
      src.nulls.push_back(keys[k].nullable
                              ? u.IfElse(
                                    u.b.CreateIsNull(src.null_arr), "sk.hn",
                                    [&]() -> Val* { return null_ptr; },
                                    [&]() -> Val* {
                                      return u.LoadAt(u.ptr, src.null_arr,
                                                      u.I64(k), 8);
                                    })
                              : null_ptr);
    }
    return src;
  };
  // `(cell, is_null)` of `key` in physical row `phys`.
  auto resolve = [&](const Source& src, const SortKeyIr& key, Val* phys,
                     Val* row_null) -> std::pair<Val*, Val*> {
    Val* untyped =
        u.Eq(key.kind, u.I64(static_cast<uint64_t>(JitSortKeyKind::kNull)));
    Val* maybe_null = u.And(key.nullable, u.Not(untyped));
    if (src.row != nullptr) {
      Val* bit_null = u.IfElse(
          maybe_null, "sk.rn",
          [&]() -> Val* {
            Val* byte =
                u.Load(u.i8,
                       u.b.CreateInBoundsGEP(u.i8, src.row,
                                             u.LShr(key.null_bit, u.I64(3))),
                       1);
            return u.b.CreateTrunc(
                u.LShr(u.Z64(byte), u.And(key.null_bit, u.I64(7))), u.i1);
          },
          [&]() -> Val* { return BFalse(u); });
      return {u.b.CreateGEP(u.i8, src.row, key.row_off),
              u.Or(untyped, bit_null)};
    }
    auto flag = [&](Val* mask) {
      return u.b.CreateTrunc(u.LShr(mask, key.index), u.i1);
    };
    const auto* fixed = llvm::dyn_cast<llvm::ConstantInt>(key.index);
    const bool hoisted = fixed != nullptr && !src.vals.empty();
    Val* is_const = flag(src.const_mask);
    Val* flat_null = u.IfElse(
        u.And(maybe_null, u.Not(u.Or(row_null, is_const))), "sk.cn",
        [&]() -> Val* {
          Val* bm = nullptr;
          if (hoisted) {
            bm = src.nulls[fixed->getZExtValue()];
          } else {
            bm = u.IfElse(
                u.b.CreateIsNull(src.null_arr), "sk.cna",
                [&]() -> Val* { return null_ptr; },
                [&]() -> Val* {
                  return u.LoadAt(u.ptr, src.null_arr, key.index, 8);
                });
          }
          return EmitLaneNulls(1U, bm, phys, /*maybe_absent=*/true);
        },
        [&]() -> Val* { return BFalse(u); });
    Val* is_null =
        u.Or(u.Or(untyped, row_null),
             u.Or(flat_null, u.And(is_const, flag(src.const_null_mask))));
    Val* base = u.IfElse(
        untyped, "sk.cb", [&]() -> Val* { return null_ptr; },
        [&]() -> Val* {
          return hoisted ? src.vals[fixed->getZExtValue()]
                         : u.LoadAt(u.ptr, src.val_arr, key.index, 8);
        });
    Val* off =
        u.Sel(u.Or(is_const, is_null), u.I64(0), u.Mul(phys, key.stride));
    return {u.b.CreateGEP(u.i8, base, off), is_null};
  };
  auto step_key = [&](LFn* fn, const Source& src, const SortKeyIr& key,
                      Val* phys, Val* row_null, Val* dst, Val* fence,
                      SortKeyStepState st) {
    const auto [cell, is_null] = resolve(src, key, phys, row_null);
    const SortKeySink sink{u, fn, dst,
                           fencing ? u.b.CreateIsNotNull(dst) : nullptr, fence};
    return EmitSortKey(sink, key, cell, is_null, st, layout.has_variable_len);
  };
  auto private_fn = [&](const char* name, llvm::ArrayRef<Ty*> args) {
    LFn* fn = u.CreateFn(u.i64, args, name, LFn::PrivateLinkage,
                         /*noalias=*/{}, /*readonly=*/{0}, /*writeonly=*/{1},
                         /*nocapture=*/{0, 1});
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    fn->addFnAttr(llvm::Attribute::NoInline);
    u.Entry(fn);
    return fn;
  };
  // Table-driven step: `(row or desc, dst, phys, k | row_null << 32 |
  // tb << 33 | state << 34)` -> `state | tb << 8`. Out of line so its registers
  // never compete with the row loop's.
  LFn* key_fn = nullptr;
  if (table_driven) {
    key_fn = private_fn("tinylamb_sort_enc_key", {u.ptr, u.ptr, u.i64, u.i64});
#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
    if (tier != jit_detail::JitCompileTier::kTierD) {
      key_fn->setCallingConv(llvm::CallingConv::PreserveMost);
    }
#else
    (void)tier;
#endif
    Val* packed = key_fn->getArg(3);
    auto bits = [&](uint64_t shift, uint64_t mask) {
      return u.And(u.LShr(packed, u.I64(shift)), u.I64(mask));
    };
    const Source src = from_rows ? Source{.row = key_fn->getArg(0)}
                                 : columns_of(key_fn->getArg(0));
    const auto st = step_key(
        key_fn, src, table_key(bits(0, UINT32_MAX)), key_fn->getArg(2),
        u.Ne(bits(32, 1), u.I64(0)), key_fn->getArg(1),
        fencing ? DescField(key_fn->getArg(0), &Desc::fence_key) : nullptr,
        {u.b.CreateTrunc(bits(34, 3), u.i8),
         u.b.CreateTrunc(bits(33, 1), u.i8)});
    Ret(u, u.Or(u.Z64(st.state), u.Shl(u.Z64(st.row_tb), u.I64(8))));
  }
  // Encodes one row. `after_key(k, state)` may leave the function early.
  auto encode_row = [&](LFn* fn, const Source& src, Val* phys, Val* row_null,
                        Val* dst, Val* fence, Val* tb0,
                        auto&& after_key) -> SortKeyStepState {
    SortKeyStepState st{I8(u, 0), tb0};
    if (!table_driven) {
      for (size_t k = 0; k < keys.size(); ++k) {
        st = step_key(fn, src, fixed_key(k), phys, row_null, dst, fence, st);
        if (k + 1U < keys.size()) after_key(st);
      }
      return st;
    }
    const auto res = EmitLoopRegion<1U>(
        fn, u.I64(0), u.I64(keys.size()), {st.state, st.row_tb}, "sk.k",
        [&](Val* k, const auto& s) -> vector<Val*> {
          Val* packed = u.Or(u.Or(k, u.Shl(u.Z64(row_null), u.I64(32))),
                             u.Or(u.Shl(u.Z64(s[1]), u.I64(33)),
                                  u.Shl(u.Z64(s[0]), u.I64(34))));
          auto* call = u.b.CreateCall(
              key_fn, {src.row ? src.row : src.desc, dst, phys, packed});
          call->setCallingConv(key_fn->getCallingConv());
          Val* r = call;
          const SortKeyStepState n{u.b.CreateTrunc(r, u.i8),
                                   u.b.CreateTrunc(u.LShr(r, u.I64(8)), u.i8)};
          after_key(n);
          return {n.state, n.row_tb};
        });
    return {res[0], res[1]};
  };

  const auto feats = jit_detail::TryGetHostTargetFeaturesLE();
  const unsigned w = feats ? jit_detail::SimdLaneWidth64(*feats) : 1U;
  const bool simd = w >= 2U && keys.size() == 1U && layout.key_width == 8U &&
                    IsSimdFixed8SortKey(keys[0]);
  auto image_of = [&](Val* raw) {
    return EmitSortDirection(u, EmitSortable64(u, keys[0].kind, raw),
                             u.b.getInt1(keys[0].ascending));
  };
  auto open = [&](const char* name, bool has_tb_out) {
    LFn* fn = has_tb_out ? u.CreateFn(u.i64, {u.i64, u.ptr, u.ptr, u.ptr}, name,
                                      LFn::ExternalLinkage, /*noalias=*/{2, 3},
                                      /*readonly=*/{1}, /*writeonly=*/{2, 3},
                                      /*nocapture=*/{1, 2, 3})
                         : u.CreateFn(u.i64, {u.i64, u.ptr, u.ptr}, name,
                                      LFn::ExternalLinkage, /*noalias=*/{2},
                                      /*readonly=*/{1}, /*writeonly=*/{2},
                                      /*nocapture=*/{1, 2});
    fn->addFnAttr(llvm::Attribute::NoUnwind);
    fn->addFnAttr(llvm::Attribute::WillReturn);
    fn->addParamAttr(0, llvm::Attribute::NoUndef);
    if (!from_rows)
      jit_detail::SetParamNonNullAlignDeref(fn, 1, alignof(void*),
                                            sizeof(Desc));
    return fn;
  };
  // `(phys, row_null)` of input row `i`.
  auto physical = [&](Val* selection, Val* i) -> std::pair<Val*, Val*> {
    Val* phys = u.IfElse(
        u.b.CreateIsNull(selection), "sk.sel", [&]() -> Val* { return i; },
        [&]() -> Val* { return u.Z64(u.LoadAt(u.i32, selection, i, 4)); });
    return {phys, u.And(u.b.CreateIsNotNull(selection),
                        u.Eq(phys, u.I64(uint64_t{kNullRowIndex})))};
  };
  // Runs `body(vec_end)` when the only column is dense, returning the first
  // scalar row and `body`'s result (or `init`).
  auto dense_prefix = [&](LFn* fn, Val* count, Val* dense, Val* init,
                          auto&& body) -> std::pair<Val*, Val*> {
    BB* pre = u.b.GetInsertBlock();
    BB* vec = u.BB(fn, "sk.vec");
    BB* rest = u.BB(fn, "sk.rest");
    CBr(u, dense, vec, rest);
    SetIP(u, vec);
    Val* vec_end = u.And(count, u.I64(~uint64_t{w - 1U}));
    Val* r = body(vec_end);
    BB* vec_done = u.b.GetInsertBlock();
    Br(u, rest);
    SetIP(u, rest);
    return {u.Phi2(u.i64, u.I64(0), pre, vec_end, vec_done),
            u.Phi2(u.i64, init, pre, r, vec_done)};
  };
  auto dense_column = [&](Val* desc) {
    return u.And(u.b.CreateIsNull(DescField(desc, &Desc::selection)),
                 u.Eq(DescField(desc, &Desc::const_mask), u.I64(0)));
  };
  auto store_images = [&](Val* image, Val* out_keys, Val* i) {
    u.b.CreateAlignedStore(EmitBigEndian(u, image),
                           u.b.CreateInBoundsGEP(u.i64, out_keys, i),
                           llvm::Align(1));
  };

  if (!fencing) {
    // tinylamb_sort_norm_{cols,rows}(count, desc | row_ptrs, out_keys) ->
    // needs_tiebreak, or UINT64_MAX on a null row pointer.
    LFn* fn =
        open(from_rows ? "tinylamb_sort_norm_rows" : "tinylamb_sort_norm_cols",
             /*has_tb_out=*/false);
    u.Entry(fn);
    Val *count = fn->getArg(0), *in = fn->getArg(1), *out_keys = fn->getArg(2);
    BB* bad_row = from_rows ? u.BB(fn, "snr.nullrow") : nullptr;
    auto require_row = [&](Val* missing) {
      BB* ok = u.BB(fn, "snr.ok");
      CBr(u, missing, bad_row, ok, u.UnlikelyWeights());
      SetIP(u, ok);
    };
    const Source cols = from_rows ? Source{} : columns_of(in);
    Val* start = u.I64(0);
    if (simd) {
      start =
          dense_prefix(
              fn, count, from_rows ? BTrue(u) : dense_column(in), u.I64(0),
              [&](Val* vec_end) -> Val* {
                EmitLoopRegion(
                    w, fn, u.I64(0), vec_end, {}, "sn.simd",
                    [&](Val* i, const auto&) -> vector<Val*> {
                      Val* raw = nullptr;
                      if (from_rows) {
                        // L7: warm the row two groups ahead.
                        Val* q = u.Add(i, u.I64(w + 8U));
                        EmitPrefetch(u,
                                     u.LoadAt(u.ptr, in,
                                              u.Sel(u.Ult(q, count), q, i), 8),
                                     false);
                        Val* rows = EmitLaneLoad(w, u.ptr, in, i);
                        require_row(u.b.CreateOrReduce(u.b.CreateIsNull(rows)));
                        raw = llvm::PoisonValue::get(
                            llvm::FixedVectorType::get(u.i64, w));
                        for (unsigned k = 0; k < w; ++k) {
                          Val* cell = u.b.CreateGEP(
                              u.i8, u.b.CreateExtractElement(rows, u.I64(k)),
                              u.I64(keys[0].row_byte_offset));
                          raw = u.b.CreateInsertElement(
                              raw, u.Load(u.i64, cell, 1), u.I64(k));
                        }
                      } else {
                        raw = EmitLaneLoad(w, u.i64, cols.vals[0], i);
                      }
                      store_images(image_of(raw), out_keys, i);
                      return {};
                    });
                return u.I64(0);
              })
              .first;
    }
    const auto res = EmitLoopRegion<1U>(
        fn, start, count, {I8(u, 0)}, "sn",
        [&](Val* i, const auto& s) -> vector<Val*> {
          Source src = cols;
          Val *phys = i, *row_null = BFalse(u);
          if (from_rows) {
            src.row = u.LoadAt(u.ptr, in, i, 8);
            require_row(u.b.CreateIsNull(src.row));
          } else {
            std::tie(phys, row_null) =
                physical(DescField(in, &Desc::selection), i);
          }
          Val* dst =
              u.b.CreateGEP(u.i8, out_keys, u.Mul(i, u.I64(layout.key_width)));
          return {encode_row(fn, src, phys, row_null, dst, nullptr, s[0],
                             [](const SortKeyStepState&) {})
                      .row_tb};
        });
    Ret(u, u.Z64(res[0]));
    if (bad_row != nullptr) {
      SetIP(u, bad_row);
      Ret(u, u.I64(UINT64_MAX));
    }
    return true;
  }

  // tinylamb_sort_fence_cols(count, desc, out_rows, out_needs_tb) -> out_n:
  // keeps the rows whose encoded key sorts before `fence_key`.
  // `emit_fence_row` returns through (keep, tb): inline for one key, otherwise
  // out of line so the row loop's state never competes with the key encoder's
  // registers.
  struct Fence {
    Val *key, *strict, *need_rest;
  };
  auto fence_of = [&](Val* desc) {
    Val* flags = DescField(desc, &Desc::flags);
    return Fence{DescField(desc, &Desc::fence_key),
                 u.Ne(u.And(flags, u.I64(1)), u.I64(0)),
                 u.Ne(u.And(flags, u.I64(2)), u.I64(0))};
  };
  auto emit_fence_row = [&](LFn* fn, const Source& src, const Fence& fence,
                            Val* dst, Val* phys,
                            Val* row_null) -> std::pair<Val*, Val*> {
    BB* accept = u.BB(fn, "sf.acc");
    BB* done = u.BB(fn, "sf.done");
    auto* tb = llvm::PHINode::Create(u.i8, 0, "sf.tb", accept);
    auto* keep = llvm::PHINode::Create(u.i1, 0, "sf.keep", done);
    const SortKeyStepState st = encode_row(
        fn, src, phys, row_null, dst, fence.key, I8(u, 0),
        [&](const SortKeyStepState& s) {
          // Later keys cannot change a decided comparison.
          BB* undecided = u.BB(fn, "sf.nr");
          BB* next = u.BB(fn, "sf.k");
          keep->addIncoming(BFalse(u), u.b.GetInsertBlock());
          CBr(u, u.Eq(s.state, I8(u, 2)), done, undecided);
          SetIP(u, undecided);
          tb->addIncoming(s.row_tb, undecided);
          CBr(u, u.And(u.Eq(s.state, I8(u, 1)), u.Not(fence.need_rest)), accept,
              next);
          SetIP(u, next);
        });
    Val* before =
        u.Sel(fence.strict, u.Eq(st.state, I8(u, 1)), u.Ne(st.state, I8(u, 2)));
    tb->addIncoming(st.row_tb, u.b.GetInsertBlock());
    keep->addIncoming(BFalse(u), u.b.GetInsertBlock());
    CBr(u, before, accept, done);
    SetIP(u, accept);
    keep->addIncoming(BTrue(u), accept);
    Br(u, done);
    SetIP(u, done);
    auto* out_tb = u.b.CreatePHI(u.i8, 4, "sf.otb");
    for (BB* from : keep->blocks())
      out_tb->addIncoming(from == accept ? static_cast<Val*>(tb) : I8(u, 0),
                          from);
    return {keep, out_tb};
  };
  LFn* row_fn = nullptr;
  if (keys.size() >= 2U) {
    row_fn =
        private_fn("tinylamb_sort_fence_row", {u.ptr, u.ptr, u.i64, u.i64});
#if defined(__clang__) && (defined(__x86_64__) || defined(__aarch64__))
    if (tier != jit_detail::JitCompileTier::kTierD) {
      row_fn->setCallingConv(llvm::CallingConv::PreserveMost);
    }
#endif
    jit_detail::SetParamNonNullAlignDeref(row_fn, 0, alignof(void*),
                                          sizeof(Desc));
    const auto [keep, tb] =
        emit_fence_row(row_fn, columns_of(row_fn->getArg(0)),
                       fence_of(row_fn->getArg(0)), row_fn->getArg(1),
                       row_fn->getArg(2), u.Ne(row_fn->getArg(3), u.I64(0)));
    Ret(u, u.Or(u.Z64(keep), u.Shl(u.Z64(tb), u.I64(1))));
  }
  LFn* fn = open("tinylamb_sort_fence_cols", /*has_tb_out=*/true);
  u.Entry(fn);
  Val *count = fn->getArg(0), *desc = fn->getArg(1);
  Val *out_rows = fn->getArg(2), *out_tb = fn->getArg(3);
  Val* selection = DescField(desc, &Desc::selection);
  Val* out_keys = DescField(desc, &Desc::out_keys);
  const Source cols = row_fn == nullptr ? columns_of(desc) : Source{};
  const Fence fence = row_fn == nullptr ? fence_of(desc) : Fence{};
  Val *start = u.I64(0), *n0 = u.I64(0);
  if (simd) {
    std::tie(start, n0) = dense_prefix(
        fn, count, dense_column(desc), u.I64(0), [&](Val* vec_end) -> Val* {
          Val* bound = u.b.CreateVectorSplat(
              w, EmitBigEndian(u, u.Load(u.i64, fence.key, 1)));
          return EmitLoopRegion(
              w, fn, u.I64(0), vec_end, {u.I64(0)}, "sf.simd",
              [&](Val* i, const auto& s) -> vector<Val*> {
                Val* image = image_of(EmitLaneLoad(w, u.i64, cols.vals[0], i));
                Val* keep = u.Sel(fence.strict, u.Ult(image, bound),
                                  u.Ule(image, bound));
                BB* write = u.BB(fn, "sf.wk");
                BB* written = u.BB(fn, "sf.wkd");
                CBr(u, u.b.CreateIsNotNull(out_keys), write, written);
                SetIP(u, write);
                EmitCompressStore(u, fn, EmitBigEndian(u, image), out_keys,
                                  s[0], keep, w, /*is_64=*/true, *feats);
                Br(u, written);
                SetIP(u, written);
                return {
                    EmitAppendRows(u, fn, keep, i, out_rows, s[0], w, *feats)};
              })[0];
        });
  }
  const auto res = EmitLoopRegion<1U>(
      fn, start, count, {n0, I8(u, 0)}, "sf",
      [&](Val* i, const auto& s) -> vector<Val*> {
        const auto [phys, row_null] = physical(selection, i);
        Val* dst = u.Sel(u.b.CreateIsNull(out_keys), null_ptr,
                         u.b.CreateGEP(u.i8, out_keys,
                                       u.Mul(s[0], u.I64(layout.key_width))));
        Val *keep = nullptr, *tb = nullptr;
        if (row_fn != nullptr) {
          auto* call =
              u.b.CreateCall(row_fn, {desc, dst, phys, u.Z64(row_null)});
          call->setCallingConv(row_fn->getCallingConv());
          Val* r = call;
          keep = u.b.CreateTrunc(r, u.i1);
          tb = u.b.CreateTrunc(u.LShr(r, u.I64(1)), u.i8);
        } else {
          std::tie(keep, tb) =
              emit_fence_row(fn, cols, fence, dst, phys, row_null);
        }
        Val* n = EmitAppendPair(fn, keep, u.i32, i, out_rows, nullptr, nullptr,
                                /*build_optional=*/false, s[0]);
        return {n, u.Or(s[1], tb)};
      });
  u.b.CreateAlignedStore(res[1], out_tb, llvm::Align(1));
  Ret(u, res[0]);
  return true;
}

// tinylamb_sort_cmp_rows(lhs, rhs) -> int32_t (-1, 0, +1) over two row
// pointers.
bool CodegenBuilder::EmitSortCompareRows(span<const JitSortKeySpec> keys) {
  LFn* fn = u.CreateFn(u.i32, {u.ptr, u.ptr}, "tinylamb_sort_cmp_rows",
                       LFn::ExternalLinkage, /*noalias=*/{},
                       /*readonly=*/{0, 1}, /*writeonly=*/{},
                       /*nocapture=*/{0, 1});
  fn->addFnAttr(llvm::Attribute::NoUnwind);
  fn->addFnAttr(llvm::Attribute::WillReturn);
  u.Entry(fn);
  Val *lhs = fn->getArg(0), *rhs = fn->getArg(1);
  // Returns `less ? -1 : 1` (mirrored when `!forward`) once `differ` holds.
  auto decide = [&](Val* differ, Val* less, bool forward) {
    BB* out = u.BB(fn, "sc.diff");
    BB* next = u.BB(fn, "sc.eq");
    CBr(u, differ, out, next);
    SetIP(u, out);
    Val *neg = u.I32(~uint32_t{0}), *pos = u.I32(1);
    Ret(u, forward ? u.Sel(less, neg, pos) : u.Sel(less, pos, neg));
    SetIP(u, next);
  };
  {
    BB* same = u.BB(fn, "sc.same");
    BB* start = u.BB(fn, "sc.k0");
    CBr(u, u.Eq(lhs, rhs), same, start);
    SetIP(u, same);
    Ret(u, u.I32(0));
    SetIP(u, start);
  }
  for (const JitSortKeySpec& spec : keys) {
    if (spec.kind == JitSortKeyKind::kNull) continue;
    BB* next = u.BB(fn, "sc.k");
    if (spec.nullable) {
      auto is_null = [&](Val* row) {
        Val* byte = u.Load(
            u.i8,
            u.b.CreateInBoundsGEP(u.i8, row, u.I64(spec.null_bit_index >> 3U)),
            1);
        return u.b.CreateTrunc(
            u.LShr(u.Z64(byte), u.I64(spec.null_bit_index & 7U)), u.i1);
      };
      Val *nl = is_null(lhs), *nr = is_null(rhs);
      decide(u.Ne(nl, nr), nl, spec.nulls_first);
      BB* values = u.BB(fn, "sc.bv");
      CBr(u, nl, next, values);
      SetIP(u, values);
    }
    auto at = [&](Val* row, uint64_t off) {
      return u.b.CreateInBoundsGEP(u.i8, row,
                                   u.I64(spec.row_byte_offset + off));
    };
    auto compare = [&](Val* a, Val* b) {
      decide(u.Ne(a, b), u.Ult(a, b), spec.ascending);
    };
    for (const SortWord& w : SortWordsOf(spec.kind)) {
      compare(EmitSortWord(u, w, at(lhs, 0)), EmitSortWord(u, w, at(rhs, 0)));
    }
    if (spec.kind == JitSortKeyKind::kVarChar ||
        spec.kind == JitSortKeyKind::kBytes) {
      Val *ll = u.Load(u.i32, at(lhs, 0), 1),
          *lr = u.Load(u.i32, at(rhs, 0), 1);
      auto big = [&](Ty* ty, Val* row, uint64_t off) {
        return EmitBigEndian(u, u.Load(ty, at(row, off), 1));
      };
      compare(big(u.i32, lhs, 4), big(u.i32, rhs, 4));
      // Equal prefixes: inline strings differ in their zero-padded tail or in
      // length; others compare their remaining common bytes.
      BB* tail = u.BB(fn, "sc.inl");
      BB* heap = u.BB(fn, "sc.ext");
      BB* bytes = u.BB(fn, "sc.mc");
      BB* length = u.BB(fn, "sc.len");
      auto is_inline = [&](Val* len) {
        return u.Ule(len, u.I32(StringSlice::kInlineLimit));
      };
      CBr(u, u.And(is_inline(ll), is_inline(lr)), tail, heap);
      SetIP(u, tail);
      compare(big(u.i64, lhs, 8), big(u.i64, rhs, 8));
      Br(u, length);
      SetIP(u, heap);
      Val* common = u.Sel(u.Ule(ll, lr), ll, lr);
      CBr(u, u.Ult(u.I32(4), common), bytes, length);
      SetIP(u, bytes);
      auto data = [&](Val* row, Val* len) {
        Val* p = u.IfElse(
            is_inline(len), "sc.d", [&]() -> Val* { return at(row, 4); },
            [&]() -> Val* { return u.Load(u.ptr, at(row, 8), 1); });
        return u.b.CreateInBoundsGEP(u.i8, p, u.I64(4));
      };
      Val *dl = data(lhs, ll), *dr = data(rhs, lr);
      Val* mc = EmitMemcmp(u, dl, dr, u.Z64(u.Sub(common, u.I32(4))));
      decide(u.Ne(mc, u.I32(0)), u.Slt(mc, u.I32(0)), spec.ascending);
      Br(u, length);
      SetIP(u, length);
      compare(ll, lr);
    }
    Br(u, next);
    SetIP(u, next);
  }
  Ret(u, u.I32(0));
  return true;
}

}  // namespace jit_detail

optional<JitInt64Kernels> JitInt64Kernels::LookupSortStage(
    span<const JitSortKeySpec> keys) {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return std::nullopt;
  }
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
  auto impl =
      SortStageCacheInst().Lookup(BuildSortCacheKey(keys, tier, prefer_w));
  return Impl::Wrap(std::move(impl), /*cache_hit=*/true);
}

void* JitInt64Kernels::Impl::EnsureSortVariant(SortStageVariant v) noexcept {
  const auto vidx = static_cast<size_t>(v);
  if (vidx >= kSortVariantCount || jit_detail::IsJitProcessExiting()) {
    return nullptr;
  }
  if (void* existing = sort_fns[vidx].load(std::memory_order_acquire)) {
    return existing;
  }
  const auto failed_is_suppressed = [&](uint64_t failed_ep) noexcept {
    return failed_ep == UINT64_MAX ||
           (failed_ep != 0 && failed_ep == jit_detail::g_jit_reclaim_epoch.load(
                                               std::memory_order_acquire));
  };
  if (failed_is_suppressed(
          sort_failed_epoch[vidx].load(std::memory_order_acquire))) {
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
  std::unique_lock lk(sort_mu_);
  if (jit_detail::IsJitProcessExiting()) return nullptr;
  if (void* existing = sort_fns[vidx].load(std::memory_order_relaxed)) {
    return existing;
  }
  const uint64_t epoch_before =
      jit_detail::g_jit_reclaim_epoch.load(std::memory_order_acquire);
  if (failed_is_suppressed(
          sort_failed_epoch[vidx].load(std::memory_order_relaxed))) {
    return nullptr;
  }
  const char* sym = "tinylamb_sort_norm_cols";
  switch (v) {
    case SortStageVariant::kNormCols:
      sym = "tinylamb_sort_norm_cols";
      break;
    case SortStageVariant::kNormRows:
      sym = "tinylamb_sort_norm_rows";
      break;
    case SortStageVariant::kFenceCols:
      sym = "tinylamb_sort_fence_cols";
      break;
    case SortStageVariant::kCmpRows:
      sym = "tinylamb_sort_cmp_rows";
      break;
  }
  void* fn = nullptr;
  size_t charged_bytes = 0;
  const bool is_col_variant =
      v == SortStageVariant::kNormCols || v == SortStageVariant::kFenceCols;
  try {
    InitializeLlvm();
    const auto t0 = Clock::now();
    auto compile_sort = [&]() -> CompiledModPtr {
      IrUnit u("tinylamb_sort_stage");
      CodegenBuilder cb(u);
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
      const span<const JitSortKeySpec> keys(key_ptr, sort_layout.key_count);
      if (!cb.EmitSortStage(keys, sort_layout, v, tier)) {
        return nullptr;
      }
      ApplyPreferVectorWidth(*u.mod, tier, sort_prefer_w);
      return u.Compile("tinylamb_sort_stage", tier);
    };
    CompiledModPtr handle;
    if (is_col_variant && !sort_col_cache_key.empty()) {
      string col_key;
      col_key.reserve(sort_col_cache_key.size() + 1U);
      col_key.push_back(static_cast<char>('0' + vidx));
      col_key.append(sort_col_cache_key);
      bool col_hit = false;
      handle = SortColCacheInst().GetOrCompile(
          col_key, compile_sort,
          [](const CompiledModPtr& h) { return h ? h->ChargedBytes() : 0; },
          &col_hit);
      charged_bytes = 0;
    } else {
      handle = compile_sort();
      charged_bytes = handle ? handle->ChargedBytes() : 0;
    }
    if (!handle) {
      sort_failed_epoch[vidx].store(epoch_before, std::memory_order_release);
      return nullptr;
    }
    switch (v) {
      case SortStageVariant::kNormCols:
        fn = reinterpret_cast<void*>(handle->Lookup<SortNormColsFn>(sym));
        break;
      case SortStageVariant::kNormRows:
        fn = reinterpret_cast<void*>(handle->Lookup<SortNormRowsFn>(sym));
        break;
      case SortStageVariant::kFenceCols:
        fn = reinterpret_cast<void*>(handle->Lookup<SortFenceColsFn>(sym));
        break;
      case SortStageVariant::kCmpRows:
        fn = reinterpret_cast<void*>(handle->Lookup<SortCmpRowsFn>(sym));
        break;
    }
    if (fn == nullptr) {
      sort_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
      return nullptr;
    }
    shared_ptr<const jit_detail::CompiledModuleHandle> handle_pin;
    if (charged_bytes > 0) handle_pin = handle;
    sort_jits[vidx] = std::move(handle);
    sort_fns[vidx].store(fn, std::memory_order_release);
    sort_failed_epoch[vidx].store(0, std::memory_order_release);
    compile_ms.store(compile_ms.load(std::memory_order_relaxed) + ElapsedMs(t0),
                     std::memory_order_relaxed);
    lk.unlock();
    if (charged_bytes > 0 && !jit_detail::IsJitProcessExiting()) {
      try {
        if (sort_cache_key.empty() ||
            !SortStageCacheInst().AddEntryBytes(sort_cache_key, this,
                                                charged_bytes)) {
          handle_pin->RecordOrphanBytes(charged_bytes);
        }
      } catch (...) {
        handle_pin->RecordOrphanBytes(charged_bytes);
      }
    }
    return fn;
  } catch (...) {
    sort_failed_epoch[vidx].store(UINT64_MAX, std::memory_order_release);
    return nullptr;
  }
}

optional<JitInt64Kernels> JitInt64Kernels::CompileSortStage(
    span<const JitSortKeySpec> keys) {
  const SortKeyLayout layout = SortKeyLayout::Build(keys);
  if (!layout.Valid()) {
    return std::nullopt;
  }
  const auto tier =
      jit_detail::ResolveJitCompileTier(jit_detail::JitCompileTier::kTierA);
  const uint16_t prefer_w = jit_detail::PreferJitVectorWidth();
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
        out->sort_col_cache_key = BuildSortColumnCacheKey(keys, tier, prefer_w);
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
}  // namespace

const SortKeyLayout& JitInt64Kernels::SortLayout() const noexcept {
  static const SortKeyLayout kEmpty{};
  return impl_ ? impl_->sort_layout : kEmpty;
}

bool JitInt64Kernels::EncodeSortKeysColumns(
    const SortColumnArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) {
    return false;
  }
  const SortKeyLayout& layout = impl_->sort_layout;
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.out_diff_mask != nullptr) {
    std::memset(args.out_diff_mask, 0, layout.key_width);
  }
  if (args.count == 0) {
    return true;
  }
  const span<const JitSortKeySpec> keys(impl_->sort_specs.data(),
                                        layout.key_count);
  if (args.out_keys == nullptr ||
      !ValidateSortColInputs(keys, args.col_vals, args.const_mask,
                             args.const_null_mask)) {
    return false;
  }
  constexpr auto kV = Impl::SortStageVariant::kNormCols;
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw_fn = impl_->sort_fns[kIdx].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (raw_fn == nullptr) raw_fn = impl_->EnsureSortVariant(kV);
#endif
  if (raw_fn == nullptr) return false;
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->sort_jits[kIdx])
    impl_->sort_jits[kIdx]->RecordExecution(args.count);
#endif
  const Impl::SortColDesc desc{args.col_vals, args.col_nulls, args.selection,
                               args.const_mask, args.const_null_mask};
  const uint64_t tb = CallJit(reinterpret_cast<Impl::SortNormColsFn>(raw_fn),
                              U64(args.count), &desc, args.out_keys);
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = static_cast<uint8_t>(tb != 0ULL ? 1U : 0U);
  }
  ComputeSortDiffMask(args.out_keys, args.count, layout.key_width,
                      args.out_diff_mask);
  return true;
}

bool JitInt64Kernels::EncodeSortKeysRows(
    const SortRowArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) {
    return false;
  }
  const SortKeyLayout& layout = impl_->sort_layout;
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.out_diff_mask != nullptr) {
    std::memset(args.out_diff_mask, 0, layout.key_width);
  }
  if (args.count == 0) {
    return true;
  }
  if (args.row_ptrs == nullptr || args.out_keys == nullptr) {
    return false;
  }
  constexpr auto kV = Impl::SortStageVariant::kNormRows;
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw_fn = impl_->sort_fns[kIdx].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (raw_fn == nullptr) raw_fn = impl_->EnsureSortVariant(kV);
#endif
  if (raw_fn == nullptr) return false;
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->sort_jits[kIdx])
    impl_->sort_jits[kIdx]->RecordExecution(args.count);
#endif
  const uint64_t tb = CallJit(reinterpret_cast<Impl::SortNormRowsFn>(raw_fn),
                              U64(args.count), args.row_ptrs, args.out_keys);
  if (tb == UINT64_MAX) {
    return false;
  }
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = static_cast<uint8_t>(tb != 0ULL ? 1U : 0U);
  }
  ComputeSortDiffMask(args.out_keys, args.count, layout.key_width,
                      args.out_diff_mask);
  return true;
}

size_t JitInt64Kernels::FilterTopNFenceColumns(
    const SortFenceArgs& args) const noexcept {
  if (!impl_ || !impl_->sort_layout.Valid()) {
    return SIZE_MAX;
  }
  const SortKeyLayout& layout = impl_->sort_layout;
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = 0;
  }
  if (args.count == 0) {
    return 0;
  }
  const span<const JitSortKeySpec> keys(impl_->sort_specs.data(),
                                        layout.key_count);
  if (args.fence_key == nullptr || args.out_rows == nullptr ||
      !ValidateSortColInputs(keys, args.col_vals, args.const_mask,
                             args.const_null_mask)) {
    return SIZE_MAX;
  }
  constexpr auto kV = Impl::SortStageVariant::kFenceCols;
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw_fn = impl_->sort_fns[kIdx].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (raw_fn == nullptr) raw_fn = impl_->EnsureSortVariant(kV);
#endif
  if (raw_fn == nullptr) return SIZE_MAX;
  const bool strict_less = args.allow_equal_skip && layout.all_fixed_width;
  const bool need_rest =
      args.out_keys != nullptr || args.out_needs_tiebreak != nullptr;
  const uint64_t flags = (strict_less ? uint64_t{1} : uint64_t{0}) |
                         (need_rest ? uint64_t{2} : uint64_t{0});
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->sort_jits[kIdx])
    impl_->sort_jits[kIdx]->RecordExecution(args.count);
#endif
  const Impl::SortColDesc desc{
      args.col_vals,        args.col_nulls, args.selection, args.const_mask,
      args.const_null_mask, flags,          args.fence_key, args.out_keys};
  uint8_t tb = 0;
  const uint64_t out_n =
      CallJit(reinterpret_cast<Impl::SortFenceColsFn>(raw_fn), U64(args.count),
              &desc, args.out_rows, &tb);
  if (args.out_needs_tiebreak != nullptr) {
    *args.out_needs_tiebreak = tb != 0U ? 1U : 0U;
  }
  return static_cast<size_t>(out_n);
}

int32_t JitInt64Kernels::CompareSortRows(const uint8_t* lhs,
                                         const uint8_t* rhs) const noexcept {
  if (lhs == rhs) {
    return 0;
  }
  if (lhs == nullptr) {
    return -1;
  }
  if (rhs == nullptr) {
    return 1;
  }
  assert(impl_ && impl_->sort_layout.Valid());
  if (!impl_ || !impl_->sort_layout.Valid()) {
    return 0;
  }
  constexpr auto kV = Impl::SortStageVariant::kCmpRows;
  constexpr auto kIdx = static_cast<size_t>(kV);
  void* raw_fn = impl_->sort_fns[kIdx].load(std::memory_order_acquire);
#ifdef TINYLAMB_HAS_LLVM
  if (raw_fn == nullptr) raw_fn = impl_->EnsureSortVariant(kV);
#endif
  if (raw_fn == nullptr) {
    return CompareSortRowsTierC0(
        span(impl_->sort_specs.data(), impl_->sort_layout.key_count), lhs, rhs);
  }
#ifdef TINYLAMB_HAS_LLVM
  if (impl_->sort_jits[kIdx]) impl_->sort_jits[kIdx]->RecordExecution(1);
#endif
  return CallJit(reinterpret_cast<Impl::SortCmpRowsFn>(raw_fn), lhs, rhs);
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
  const uint32_t* order_p;
  uint64_t* out_bits;
  uint64_t* out_nulls;
  uint64_t m;
  uint64_t rel_lo;
  uint64_t rel_hi;
  int64_t start_delta;
  int64_t end_delta;
  uint64_t kind;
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
constexpr const char* kWinFixedRowsSym = "tinylamb_win_rows_invertible";

// Internal per-frame lazy single-function slots (each stays 1 fn/module with
// low compile latency and minimal register pressure):
//   0..3: boundary, rank, nav, rows
//   4..7: double_{rows_u, range_u, whole, bounded}
//   8..11: daba_{rows_u, range_u, whole, bounded}
constexpr size_t kWinSlotCount = 12;
constexpr std::array<const char*, kWinSlotCount> kWinKernelSyms{
    kWinBoundarySym,
    kWinRankSym,
    kWinNavSym,
    kWinFixedRowsSym,
    "tinylamb_win_double_rows_u",
    "tinylamb_win_double_range_u",
    "tinylamb_win_double_whole",
    "tinylamb_win_double_bounded",
    "tinylamb_win_daba_rows_u",
    "tinylamb_win_daba_range_u",
    "tinylamb_win_daba_whole",
    "tinylamb_win_daba_bounded"};
constexpr std::array<const char*, kWinSlotCount> kWinKernelTags{
    "tinylamb_window_boundary",      "tinylamb_window_rank",
    "tinylamb_window_nav",           "tinylamb_window_rows",
    "tinylamb_window_double_rows_u", "tinylamb_window_double_range_u",
    "tinylamb_window_double_whole",  "tinylamb_window_double_bounded",
    "tinylamb_window_daba_rows_u",   "tinylamb_window_daba_range_u",
    "tinylamb_window_daba_whole",    "tinylamb_window_daba_bounded"};

CompiledModPtr EmitWindowKernelModule(uint8_t slot,
                                      jit_detail::JitCompileTier tier) {
  if (slot >= kWinSlotCount) return nullptr;
  InitializeLlvm();
  const char* tag = kWinKernelTags[slot];
  IrUnit u(tag);
  CodegenBuilder cb(u);
  using K = JitWindowStage::Kernel;
  const K kernel = slot < 4U   ? static_cast<K>(slot)
                   : slot < 8U ? K::kDoubleScan
                               : K::kDabaExtremum;
  const uint8_t frame_slot =
      slot < 4U ? uint8_t{0} : static_cast<uint8_t>((slot - 4U) & 3U);
  if (!cb.EmitWindowKernel(kernel, tier, frame_slot)) return nullptr;
  return u.Compile(tag, tier);
}

LazyKernelFamily& WindowKernels() {
  // NOLINTNEXTLINE(cppcoreguidelines-owning-memory,cert-err58-cpp)
  static auto* const family =
      new LazyKernelFamily(kWinKernelSyms, EmitWindowKernelModule,
                           jit_detail::JitCompileTier::kTierA);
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

namespace jit_detail {
bool CodegenBuilder::EmitWindowKernel(JitWindowStage::Kernel kernel,
                                      jit_detail::JitCompileTier tier,
                                      uint8_t frame_slot) {
  using enum JitWindowStage::Kernel;
  auto load8 = [&](Ty* ty, Val* base, Val* off) {
    return u.b.CreateAlignedLoad(ty, u.b.CreateInBoundsGEP(u.i8, base, off),
                                 llvm::Align(1));
  };
  auto order_at = [&](Val* order, Val* i) -> Val* {
    return u.Z64(u.LoadAt(u.i32, order, i, alignof(uint32_t)));
  };
  // Runs the rest of the function only when `cond` holds.
  auto return_unless = [&](LFn* fn, Val* cond) {
    BB* run = u.BB(fn, "win.run");
    BB* skip = u.BB(fn, "win.skip");
    CBr(u, cond, run, skip, u.LikelyWeights());
    SetIP(u, skip);
    u.b.CreateRetVoid();
    SetIP(u, run);
  };
  // Flat single-level loop that accumulates per-row `i1` bits in an SSA `i64`
  // register and flushes each 64-bit word (or final partial word, zero-padded
  // in high bits) once with zero load-modify-store.
  auto emit_bitmask_loop = [&](LFn* fn, Val* start, Val* end, Val* out_mask,
                               Val* out_word_base, llvm::ArrayRef<Val*> inits,
                               const string& tag,
                               auto&& row_fn) -> vector<Val*> {
    Val* count = u.Sub(end, start);
    vector<Val*> loop_inits;
    loop_inits.reserve(inits.size() + 1U);
    loop_inits.push_back(u.I64(0));
    loop_inits.insert(loop_inits.end(), inits.begin(), inits.end());
    const auto res = EmitLoopRegion<1U>(
        fn, u.I64(0), count, loop_inits, tag,
        [&](Val* k, const auto& st) -> vector<Val*> {
          vector<Val*> cur_st(st.begin() + 1, st.end());
          auto [bit, nxt_st] = row_fn(u.Add(start, k), cur_st);
          Val* bpos = u.And(k, u.I64(63));
          Val* w1 = u.Or(st[0], u.Shl(u.Z64(bit), bpos));
          Val* k1 = u.b.CreateAdd(k, u.I64(1), "", true);
          Val* flush = u.Or(u.Eq(bpos, u.I64(63)), u.Eq(k1, count));
          BB* fl_bb = u.BB(fn, tag + ".fl");
          BB* fl_j = u.BB(fn, tag + ".fj");
          CBr(u, flush, fl_bb, fl_j, u.UnlikelyWeights());
          SetIP(u, fl_bb);
          u.StoreAt(u.i64, w1, out_mask,
                    u.Add(out_word_base, u.LShr(k, u.I64(6))),
                    alignof(uint64_t), true);
          Br(u, fl_j);
          SetIP(u, fl_j);
          vector<Val*> out_st;
          out_st.reserve(nxt_st.size() + 1U);
          out_st.push_back(u.Sel(flush, u.I64(0), w1));
          out_st.insert(out_st.end(), nxt_st.begin(), nxt_st.end());
          return out_st;
        },
        /*nuw_step=*/true, /*disable_vec_unroll=*/true);
    return vector<Val*>(res.begin() + 1, res.end());
  };

  if (kernel == kBoundary) {
    // tinylamb_win_boundary_mask(desc): Word64 bitmask, bit[0] = 1,
    // bit[i] = (key[i] != key[i - 1]).
    using Desc = WinBoundaryDesc;
    LFn* fn = OpenDescFn(u.void_ty, kWinBoundarySym, sizeof(Desc), tier);
    Val* darg = fn->getArg(0);
    auto field = [&](auto Desc::* m) { return DescField(darg, m); };
    Val* keys = field(&Desc::keys);
    Val* order = field(&Desc::order);
    Val* n = field(&Desc::n);
    Val* stride = field(&Desc::stride);
    Val* width = field(&Desc::cmp_width);
    Val* out_mask = field(&Desc::out_mask);
    Val* unordered = u.b.CreateIsNull(order);
    return_unless(fn, u.Ne(n, u.I64(0)));
    auto key_ptr = [&](Val* i) -> Val* {
      Val* row = u.IfElse(
          unordered, "wb.ord", [&]() -> Val* { return i; },
          [&]() -> Val* { return order_at(order, i); });
      return u.b.CreateGEP(u.i8, keys, u.Mul(row, stride));
    };
    BB* done = u.BB(fn, "wb.done");
    auto scan = [&](const string& tag, auto&& key_of, auto&& differs) {
      Val* init_k = key_of(key_ptr(u.I64(0)));
      emit_bitmask_loop(
          fn, u.I64(0), n, out_mask, u.I64(0), {init_k}, tag,
          [&](Val* i, const vector<Val*>& prev) -> pair<Val*, vector<Val*>> {
            Val* q = u.Add(i, u.I64(12));
            EmitPrefetch(u, key_ptr(u.Sel(u.Ult(q, n), q, i)), false);
            Val* cur = key_of(key_ptr(i));
            Val* bit = u.Or(u.Eq(i, u.I64(0)), differs(prev[0], cur));
            return {bit, {cur}};
          });
      Br(u, done);
    };
    auto as_word = [&](Val* p) -> Val* {
      return u.b.CreateAlignedLoad(u.i64, p, llvm::Align(1));
    };
    auto as_ptr = [](Val* p) -> Val* { return p; };
    auto ne = [&](Val* a, Val* b) -> Val* { return u.Ne(a, b); };
    BB* zero_bb = u.BB(fn, "wb.cw0");
    BB* word_bb = u.BB(fn, "wb.w8");
    BB* pair_bb = u.BB(fn, "wb.w16");
    BB* any_bb = u.BB(fn, "wb.gen");
    auto* sw = u.b.CreateSwitch(width, any_bb, 3);
    sw->addCase(u.b.getInt64(0), zero_bb);
    sw->addCase(u.b.getInt64(8), word_bb);
    sw->addCase(u.b.getInt64(16), pair_bb);

    SetIP(u, zero_bb);
    u.StoreAt(u.i64, u.I64(1), out_mask, u.I64(0), alignof(uint64_t), true);
    Val* nwords = u.LShr(u.Add(n, u.I64(63)), u.I64(6));
    EmitLoopRegion<1U>(fn, u.I64(1), nwords, {}, "wb.z",
                       [&](Val* wi, const auto&) -> vector<Val*> {
                         u.StoreAt(u.i64, u.I64(0), out_mask, wi,
                                   alignof(uint64_t), true);
                         return {};
                       });
    Br(u, done);

    SetIP(u, word_bb);
    const auto feats = jit_detail::TryGetHostTargetFeaturesLE();
    const unsigned w = feats ? jit_detail::SimdLaneWidth64(*feats) : 1U;
    if (w >= 2U && (64U % w) == 0U) {
      BB* dense = u.BB(fn, "wb.w8dir");
      BB* rows = u.BB(fn, "wb.w8t");
      CBr(u, u.And(unordered, u.Eq(stride, u.I64(8))), dense, rows);
      SetIP(u, dense);
      Val* w0_end = u.Sel(u.Ult(n, u.I64(64)), n, u.I64(64));
      Val* k0 = u.LoadAt(u.i64, keys, u.I64(0), alignof(uint64_t), true);
      emit_bitmask_loop(
          fn, u.I64(0), w0_end, out_mask, u.I64(0), {k0}, "wb.dv0",
          [&](Val* i, const vector<Val*>& prev) -> pair<Val*, vector<Val*>> {
            Val* cur = u.LoadAt(u.i64, keys, i, alignof(uint64_t), true);
            return {u.Or(u.Eq(i, u.I64(0)), u.Ne(prev[0], cur)), {cur}};
          });
      Val* full_end = u.And(n, u.I64(~uint64_t{63}));
      Ty* bits_ty = u.b.getIntNTy(w);
      EmitWord64LoopRegion(
          fn, u.I64(64), full_end, {}, "wb.dv8",
          [&](Val* blk, Val* word_idx, const auto&) -> vector<Val*> {
            Val* word = u.I64(0);
            for (unsigned k = 0; k < 64U; k += w) {
              Val* pos = u.Add(blk, u.I64(k));
              Val* cmp =
                  u.Ne(EmitLaneLoad(w, u.i64, keys, u.Sub(pos, u.I64(1))),
                       EmitLaneLoad(w, u.i64, keys, pos));
              Val* lane_bits = u.Z64(u.b.CreateBitCast(cmp, bits_ty));
              word =
                  k == 0U ? lane_bits : u.Or(word, u.Shl(lane_bits, u.I64(k)));
            }
            u.StoreAt(u.i64, word, out_mask, word_idx, alignof(uint64_t), true);
            return {};
          });
      Val* tail_start = u.Sel(u.b.CreateICmpUGT(n, u.I64(64)), full_end, n);
      BB* tail_bb = u.BB(fn, "wb.dvt_go");
      CBr(u, u.Ult(tail_start, n), tail_bb, done);
      SetIP(u, tail_bb);
      Val* tprev = u.LoadAt(u.i64, keys, u.Sub(tail_start, u.I64(1)),
                            alignof(uint64_t), true);
      emit_bitmask_loop(
          fn, tail_start, n, out_mask, u.LShr(tail_start, u.I64(6)), {tprev},
          "wb.dvt",
          [&](Val* i, const vector<Val*>& prev) -> pair<Val*, vector<Val*>> {
            Val* cur = u.LoadAt(u.i64, keys, i, alignof(uint64_t), true);
            return {u.Ne(prev[0], cur), {cur}};
          });
      Br(u, done);
      SetIP(u, rows);
    }
    scan("wb.t8", as_word, ne);

    SetIP(u, pair_bb);
    auto* v16i8 = llvm::FixedVectorType::get(u.i8, 16U);
    scan(
        "wb.l16",
        [&](Val* p) -> Val* {
          return u.b.CreateAlignedLoad(v16i8, p, llvm::Align(1));
        },
        [&](Val* a, Val* b) { return u.b.CreateOrReduce(u.Ne(a, b)); });

    SetIP(u, any_bb);
    scan("wbg", as_ptr, [&](Val* a, Val* b) -> Val* {
      auto diff = [&](Ty* ty, Val* off) -> Val* {
        return u.Z64(u.Xor(load8(ty, a, off), load8(ty, b, off)));
      };
      auto fold = [&](unsigned step, Ty* ty, Val* end, Val* init) {
        return EmitLoopRegion(
            step, fn, u.I64(0), end, {init}, step == 1U ? "kn.b" : "kn.v",
            [&](Val* off, const auto& acc) -> vector<Val*> {
              return {u.Or(acc[0], diff(ty, off))};
            },
            /*nuw_step=*/true, /*disable_vec_unroll=*/true)[0];
      };
      Val* bits = u.IfElse(
          u.Ult(width, u.I64(8)), "kn",
          [&]() -> Val* { return fold(1U, u.i8, width, u.I64(0)); },
          [&]() -> Val* {
            Val* last = u.Sub(width, u.I64(8));
            return fold(8U, u.i64, last, diff(u.i64, last));
          });
      return u.Ne(bits, u.I64(0));
    });

    SetIP(u, done);
    u.b.CreateRetVoid();
    if (tier != jit_detail::JitCompileTier::kTierD) {
      TagDisjointMemOps(
          fn, "tinylamb.win_boundary",
          {{"desc", {darg}}, {"in", {keys, order}}, {"out_mask", {out_mask}}});
    }
    return true;
  }

  if (kernel == kRank) {
    // tinylamb_win_rank(desc, state): branchless ROW_NUMBER / RANK /
    // DENSE_RANK / whole-partition COUNT(*) over Word64 boundary masks (never
    // emits NULLs).
    using Desc = WinRankDesc;
    using State = WindowRankState;
    LFn* fn =
        OpenDescFn(u.void_ty, kWinRankSym, sizeof(Desc), tier, sizeof(State));
    Val* darg = fn->getArg(0);
    auto field = [&](auto Desc::* m) { return DescField(darg, m); };
    Val* st = fn->getArg(1);
    Val* order = field(&Desc::order);
    Val* part_mask = field(&Desc::part_mask);
    Val* peer_mask = field(&Desc::peer_mask);
    Val* lo = field(&Desc::lo);
    Val* hi = field(&Desc::hi);
    Val* flags = field(&Desc::mode_flags);
    Val* out_ints = field(&Desc::out_ints);
    return_unless(fn, u.Ult(lo, hi));
    Val* mode = u.And(flags, u.I64(3));
    Val* whole = DescField(st, &State::whole_val);
    Val* resumed = u.Ne(u.And(flags, u.I64(256)), u.I64(0));
    const auto res = EmitLoopRegion<1U>(
        fn, lo, hi,
        {DescField(st, &State::base), DescField(st, &State::head),
         DescField(st, &State::dense)},
        "wr", [&](Val* i, const auto& s) -> vector<Val*> {
          Val* fresh = u.Not(u.And(resumed, u.Eq(i, lo)));
          Val* is_part = u.And(
              fresh, EmitLaneNulls(1U, part_mask, i, /*maybe_absent=*/true));
          Val* is_peer = u.And(
              fresh, EmitLaneNulls(1U, peer_mask, i, /*maybe_absent=*/true));
          Val* base = u.Sel(is_part, i, s[0]);
          Val* head = u.Sel(u.Or(is_part, is_peer), i, s[1]);
          Val* dense = u.Sel(is_part, u.I64(1), u.Add(s[2], u.Z64(is_peer)));
          Val* number = u.Add(u.Sub(i, base), u.I64(1));
          Val* rank = u.Add(u.Sub(head, base), u.I64(1));
          Val* value = u.Sel(u.Ult(mode, u.I64(2)),
                             u.Sel(u.Eq(mode, u.I64(0)), number, rank),
                             u.Sel(u.Eq(mode, u.I64(2)), dense, whole));
          u.StoreAt(u.i64, value, out_ints, order_at(order, i), 8);
          return {base, head, dense};
        });
    u.Store(res[0], FieldPtr(st, &State::base));
    u.Store(res[1], FieldPtr(st, &State::head));
    u.Store(res[2], FieldPtr(st, &State::dense));
    u.b.CreateRetVoid();
    if (tier != jit_detail::JitCompileTier::kTierD) {
      TagDisjointMemOps(fn, "tinylamb.win_rank",
                        {{"desc", {darg}},
                         {"state", {st}},
                         {"in", {order, part_mask, peer_mask}},
                         {"out_ints", {out_ints}}});
    }
    return true;
  }

  struct Column {
    Val* offset;
    Val* null_byte;
    Val* null_mask;
  };
  auto column = [&](Val* offset, Val* null_bit) -> Column {
    return {offset, u.LShr(null_bit, u.I64(3)),
            u.b.CreateTrunc(u.Shl(u.I64(1), u.And(null_bit, u.I64(7))), u.i8)};
  };
  auto is_null_row = [&](const Column& c, Val* row) {
    return u.Ne(u.And(load8(u.i8, row, c.null_byte), c.null_mask), I8(u, 0));
  };

  if (kernel == kNav) {
    // tinylamb_win_nav(desc): LAG/LEAD with chunk-local Word64 `out_nulls`.
    using Desc = WinNavDesc;
    LFn* fn = OpenDescFn(u.void_ty, kWinNavSym, sizeof(Desc), tier);
    Val* darg = fn->getArg(0);
    auto field = [&](auto Desc::* m) { return DescField(darg, m); };
    Val* row_ptrs = field(&Desc::row_ptrs);
    Val* order = field(&Desc::order);
    const Column col =
        column(field(&Desc::col_off), field(&Desc::null_bit_idx));
    Val* base = field(&Desc::base);
    Val* part_end = field(&Desc::part_end);
    Val* lo = field(&Desc::lo);
    Val* hi = field(&Desc::hi);
    Val* distance = field(&Desc::nav_offset);
    Val* flags = field(&Desc::flags);
    Val* def_bits = field(&Desc::default_bits);
    Val* out_bits = field(&Desc::out_bits);
    Val* out_nulls = field(&Desc::out_nulls);
    return_unless(fn, u.Ult(lo, hi));
    Val* is_lag = u.Ne(u.And(flags, u.I64(1)), u.I64(0));
    Val* def_null = u.Ne(u.And(flags, u.I64(2)), u.I64(0));
    Val* loaded_row = nullptr;
    emit_bitmask_loop(
        fn, lo, hi, out_nulls, u.I64(0), {}, "wn",
        [&](Val* i, const vector<Val*>&) -> pair<Val*, vector<Val*>> {
          Val* in_def = u.Sel(is_lag, u.Ult(u.Sub(i, base), distance),
                              u.Ule(u.Sub(part_end, i), distance));
          BB* b_def = u.BB(fn, "wn.d");
          BB* b_in = u.BB(fn, "wn.i");
          BB* b_j = u.BB(fn, "wn.j");
          CBr(u, in_def, b_def, b_in);
          SetIP(u, b_def);
          Val* dv = u.Sel(def_null, u.I64(0), def_bits);
          Br(u, b_j);
          SetIP(u, b_in);
          Val* src_i = u.Sel(is_lag, u.Sub(i, distance), u.Add(i, distance));
          Val* row = u.LoadAt(u.ptr, row_ptrs, order_at(order, src_i), 8);
          loaded_row = row;
          Val* rn = is_null_row(col, row);
          Val* rv = u.Sel(rn, u.I64(0), load8(u.i64, row, col.offset));
          Br(u, b_j);
          SetIP(u, b_j);
          Val* bits = u.Phi2(u.i64, dv, b_def, rv, b_in);
          Val* nl = u.Phi2(u.i1, def_null, b_def, rn, b_in);
          u.StoreAt(u.i64, bits, out_bits, order_at(order, i), 8);
          return {nl, {}};
        });
    u.b.CreateRetVoid();
    if (tier != jit_detail::JitCompileTier::kTierD) {
      TagDisjointMemOps(fn, "tinylamb.win_nav",
                        {{"desc", {darg}},
                         {"row_ptrs", {row_ptrs}},
                         {"order", {order}},
                         {"row", {loaded_row}},
                         {"out_bits", {out_bits}},
                         {"out_nulls", {out_nulls}}});
    }
    return true;
  }

  if (kernel == kDoubleScan || kernel == kDabaExtremum) {
    // P2-3: unified 4-frame compiled scan (`kRowsUnbounded`, `kRangeUnbounded`,
    // `kWholePartition`, `kRowsBounded` DABA Two-Stack) for:
    //  - `kDoubleScan`: SUM/AVG(DOUBLE) via Knuth TwoSum + lazy `ExactF64Sum`
    //    (modes 0/1/2) or TwoSum-only DABA with bailout (mode 3). Returns
    //    UINT64_MAX on `ExactF64Sum` OOM, 0 on TwoSum bailout, 1 on success.
    //  - `kDabaExtremum`: MIN/MAX(INT64/DOUBLE) with strict ordered compares
    //    preserving leftmost -0.0/+0.0; returns 0 on DOUBLE NaN, 1 on success.
    using Desc = WinScanDesc;
    if (frame_slot >= 4U) return false;
    const bool is_dbl_scan = kernel == kDoubleScan;
    const bool is_bounded = frame_slot == 3U;
    const bool is_range = frame_slot == 1U;
    const size_t st_bytes =
        is_dbl_scan ? sizeof(WindowDoubleState) : sizeof(WindowDabaState);
    const char* sym = kWinKernelSyms[(is_dbl_scan ? 4U : 8U) + frame_slot];
    LFn* fn =
        OpenDescFn(u.i64, sym, is_bounded ? 0U : sizeof(Desc), tier, st_bytes);
    Val* darg = fn->getArg(0);
    Val* st = fn->getArg(1);
    auto field = [&](auto Desc::* m) { return DescField(darg, m); };
    vector<const Val*> in_bases, front_bases, back_bases, out_bits_bases;
    auto push_v = [](Val* v, vector<const Val*>& dst) -> Val* {
      if (v != nullptr) dst.push_back(v);
      return v;
    };
    Val* vals = is_bounded ? nullptr : push_v(field(&Desc::vals), in_bases);
    Val* nulls = is_bounded ? nullptr : push_v(field(&Desc::nulls), in_bases);
    Val* order_p =
        is_bounded ? nullptr : push_v(field(&Desc::order_p), in_bases);
    Val* peer_mask =
        is_range ? push_v(field(&Desc::peer_mask), in_bases) : nullptr;
    Val* out_bits =
        is_bounded ? nullptr : push_v(field(&Desc::out_bits), out_bits_bases);
    Val* out_nulls = field(&Desc::out_nulls);
    Val* peer_base = is_range ? field(&Desc::peer_base) : nullptr;
    Val* rel_lo = field(&Desc::rel_lo);
    Val* rel_hi = field(&Desc::rel_hi);
    auto ld_vals = [&]() -> Val* {
      return vals ? vals : push_v(field(&Desc::vals), in_bases);
    };
    auto ld_nulls = [&]() -> Val* {
      return nulls ? nulls : push_v(field(&Desc::nulls), in_bases);
    };
    auto ld_order_p = [&]() -> Val* {
      return order_p ? order_p : push_v(field(&Desc::order_p), in_bases);
    };
    auto ld_front = [&]() -> Val* {
      return push_v(field(&Desc::front), front_bases);
    };
    auto ld_back = [&]() -> Val* {
      return push_v(field(&Desc::back), back_bases);
    };
    auto ld_out_bits = [&]() -> Val* {
      return out_bits ? out_bits
                      : push_v(field(&Desc::out_bits), out_bits_bases);
    };
    Val* mf = is_bounded ? nullptr : field(&Desc::mode_flags);
    auto ld_subkind = [&]() -> Val* {
      Val* mfv = mf ? mf : field(&Desc::mode_flags);
      return u.And(u.LShr(mfv, u.I64(2)), u.I64(3));
    };
    Val* subkind = is_bounded ? nullptr : ld_subkind();
    Val* has_order = order_p ? u.b.CreateIsNotNull(order_p) : nullptr;
    Val* has_peer = is_range ? u.b.CreateIsNotNull(peer_mask) : nullptr;
    Ty* f64 = u.b.getDoubleTy();

    // `kDoubleScan` state pointers/flags; `kDabaExtremum` kind flags.
    Val* is_avg =
        (!is_dbl_scan || is_bounded) ? nullptr : u.Ne(subkind, u.I64(0));
    Val* ext_is_dbl = (is_dbl_scan || is_bounded)
                          ? nullptr
                          : u.b.CreateICmpUGE(subkind, u.I64(2));
    Val* ext_is_max = (is_dbl_scan || is_bounded)
                          ? nullptr
                          : u.Ne(u.And(subkind, u.I64(1)), u.I64(0));
    Val* dflags = (is_dbl_scan && !is_bounded)
                      ? DescField(st, &WindowDoubleState::flags)
                      : static_cast<Val*>(nullptr);
    Val* allow_ts = (is_dbl_scan && !is_bounded)
                        ? u.Ne(u.And(dflags, u.I64(1)), u.I64(0))
                        : static_cast<Val*>(nullptr);
    Val* init_exact = (is_dbl_scan && !is_bounded)
                          ? u.Ne(u.And(dflags, u.I64(2)), u.I64(0))
                          : BFalse(u);
    auto get_is_avg = [&]() -> Val* {
      if (!is_dbl_scan) return BFalse(u);
      return is_avg ? is_avg : u.Ne(ld_subkind(), u.I64(0));
    };
    auto get_allow_ts = [&]() -> Val* {
      if (!is_dbl_scan) return BFalse(u);
      return allow_ts ? allow_ts
                      : u.Ne(u.And(DescField(st, &WindowDoubleState::flags),
                                   u.I64(1)),
                             u.I64(0));
    };
    Val* exact_ptr = (is_dbl_scan && !is_bounded)
                         ? DescField(st, &WindowDoubleState::exact_sum)
                         : static_cast<Val*>(nullptr);
    Val* init_wlo = nullptr;
    Val* init_whi =
        frame_slot != 2U
            ? static_cast<Val*>(nullptr)
            : (is_dbl_scan ? DescField(st, &WindowDoubleState::win_hi)
                           : DescField(st, &WindowDabaState::win_hi));
    Val* init_a_val =
        is_bounded ? static_cast<Val*>(nullptr)
                   : (is_dbl_scan ? DescField(st, &WindowDoubleState::sum_bits)
                                  : DescField(st, &WindowDabaState::ext_bits));
    Val* init_a_cnt =
        is_bounded ? static_cast<Val*>(nullptr)
                   : (is_dbl_scan ? DescField(st, &WindowDoubleState::cnt)
                                  : DescField(st, &WindowDabaState::has_val));
    Val* init_flen = nullptr;
    Val* init_blen = nullptr;
    Val* init_b_val = nullptr;
    Val* init_b_cnt = nullptr;

    const bool needs_bail = !is_dbl_scan || is_bounded;
    BB* bail = needs_bail ? u.BB(fn, "ws.bail") : nullptr;
    auto require = [&](Val* ok) {
      BB* nxt = u.BB(fn, "ws.ok");
      CBr(u, ok, nxt, bail, u.LikelyWeights());
      SetIP(u, nxt);
    };
    auto dst_of = [&](Val* rel) -> Val* {
      Val* op = ld_order_p();
      Val* ho = has_order ? has_order : u.b.CreateIsNotNull(op);
      return u.IfElse(
          ho, "ws.o", [&]() -> Val* { return order_at(op, rel); },
          [&]() -> Val* { return rel; });
    };
    auto clamp_m = [&](Val* x, Val* m_val) -> Val* {
      Val* z = u.Sel(u.Slt(x, u.I64(0)), u.I64(0), x);
      return u.Sel(u.Sgt(z, m_val), m_val, z);
    };
    auto read_elem = [&](Val* idx) -> pair<Val*, Val*> {
      Val* valid =
          u.Not(EmitLaneNulls(1U, ld_nulls(), idx, /*maybe_absent=*/true));
      Val* v = u.IfElse(
          valid, "ws.lv",
          [&]() -> Val* {
            Val* raw = u.LoadAt(u.i64, ld_vals(), idx, alignof(uint64_t), true);
            if (!is_dbl_scan) {
              Val* f = u.b.CreateBitCast(raw, f64);
              Val* nan = u.And(ext_is_dbl, u.b.CreateFCmpUNO(f, f));
              require(u.Not(nan));
            }
            return raw;
          },
          [&]() -> Val* { return u.I64(0); });
      return {v, u.Z64(valid)};
    };
    auto round_exact = [&]() -> Val* {
      const auto rmem = jit_detail::HelperMemoryEffects(
          llvm::ModRefInfo::Ref, llvm::ModRefInfo::Ref, llvm::ModRefInfo::Ref);
      auto* callee = u.DeclareHelper("TinylambExactRoundBits", u.i64, {u.ptr},
                                     rmem, {0}, {}, false, true);
      return u.b.CreateCall(callee, {exact_ptr});
    };
    // Absorbs one element `(ev, ec)` into monoid `(av, ac, ex)` for modes
    // 0/1/2.
    auto call_exact_add = [&](Val* bits) {
      const auto emem = jit_detail::HelperMemoryEffects(
          llvm::ModRefInfo::ModRef, llvm::ModRefInfo::ModRef,
          llvm::ModRefInfo::ModRef);
      auto* callee =
          u.DeclareHelper("TinylambExactAddBits", u.i64, {u.ptr, u.i64, u.i64},
                          emem, {}, {0}, false, true);
      Val* ok = u.b.CreateCall(callee, {exact_ptr, bits, u.I64(1)});
      BB* fail = u.BB(fn, "ws.oom");
      BB* ok_bb = u.BB(fn, "ws.eok");
      CBr(u, u.Eq(ok, u.I64(0)), fail, ok_bb, u.UnlikelyWeights());
      SetIP(u, fail);
      Ret(u, u.I64(UINT64_MAX));
      SetIP(u, ok_bb);
    };
    auto absorb_prefix = [&](Val* av, Val* ac, Val* ex, Val* ev,
                             Val* ec) -> vector<Val*> {
      Val* valid = u.Ne(ec, u.I64(0));
      if (!is_dbl_scan) {
        Val* empty = u.Eq(ac, u.I64(0));
        Val* af = u.b.CreateBitCast(av, f64);
        Val* ef = u.b.CreateBitCast(ev, f64);
        Val* ib = u.Sel(ext_is_max, u.Sgt(ev, av), u.Slt(ev, av));
        Val* fb = u.Sel(ext_is_max, u.b.CreateFCmpOGT(ef, af),
                        u.b.CreateFCmpOLT(ef, af));
        Val* take = u.And(valid, u.Or(empty, u.Sel(ext_is_dbl, fb, ib)));
        return {u.Sel(take, ev, av), u.Or(ac, ec), ex};
      }
      BB* pre = u.b.GetInsertBlock();
      BB* on_v = u.BB(fn, "ws.v");
      BB* on_ex = u.BB(fn, "ws.ex");
      BB* on_ts = u.BB(fn, "ws.ts");
      BB* on_pr = u.BB(fn, "ws.pr");
      BB* on_seed = u.BB(fn, "ws.sd");
      BB* on_pr2 = u.BB(fn, "ws.pr2");
      BB* done_b = u.BB(fn, "ws.vd");
      CBr(u, valid, on_v, done_b, u.LikelyWeights());
      SetIP(u, on_v);
      Val* ac1 = u.Add(ac, u.I64(1));
      CBr(u, ex, on_ex, on_ts, u.UnlikelyWeights());
      SetIP(u, on_ex);
      EmitExactAdd(u, fn, exact_ptr, ev, BTrue(u));
      BB* ex_end = u.b.GetInsertBlock();
      Br(u, done_b);
      SetIP(u, on_ts);
      auto [nb, ok] = EmitInlineSumStep(u, av, ev, u.Eq(ac, u.I64(0)));
      CBr(u, u.And(allow_ts, ok), done_b, on_pr, u.LikelyWeights());
      SetIP(u, on_pr);
      CBr(u, u.Ne(ac, u.I64(0)), on_seed, on_pr2);
      SetIP(u, on_seed);
      call_exact_add(av);
      Br(u, on_pr2);
      SetIP(u, on_pr2);
      call_exact_add(ev);
      BB* pr_end = u.b.GetInsertBlock();
      Br(u, done_b);
      SetIP(u, done_b);
      auto* rv = u.b.CreatePHI(u.i64, 4);
      rv->addIncoming(av, pre);
      rv->addIncoming(av, ex_end);
      rv->addIncoming(nb, on_ts);
      rv->addIncoming(u.I64(0), pr_end);
      auto* rc = u.b.CreatePHI(u.i64, 4);
      rc->addIncoming(ac, pre);
      rc->addIncoming(ac1, ex_end);
      rc->addIncoming(ac1, on_ts);
      rc->addIncoming(ac1, pr_end);
      auto* rex = u.b.CreatePHI(u.i1, 4);
      rex->addIncoming(ex, pre);
      rex->addIncoming(BTrue(u), ex_end);
      rex->addIncoming(BFalse(u), on_ts);
      rex->addIncoming(BTrue(u), pr_end);
      return {rv, rc, rex};
    };
    // Finalizes `(av, ac, ex)` into `(bits, is_null)`.
    auto finalize_val = [&](Val* av, Val* ac, Val* ex) -> pair<Val*, Val*> {
      Val* nl = u.Eq(ac, u.I64(0));
      if (!is_dbl_scan) return {u.Sel(nl, u.I64(0), av), nl};
      Val* bits = u.IfElse(
          nl, "ws.fn", [&]() -> Val* { return u.I64(0); },
          [&]() -> Val* {
            Val* sb = is_bounded ? av
                                 : u.IfElse(
                                       ex, "ws.fr",
                                       [&]() -> Val* { return round_exact(); },
                                       [&]() -> Val* { return av; });
            return u.IfElse(
                get_is_avg(), "ws.fa",
                [&]() -> Val* {
                  return u.b.CreateBitCast(
                      u.b.CreateFDiv(u.b.CreateBitCast(sb, f64),
                                     u.b.CreateUIToFP(ac, f64)),
                      u.i64);
                },
                [&]() -> Val* { return sb; });
          });
      return {bits, nl};
    };
    // Left-to-right monoid merge for DABA (`a` is earlier/left, `b` is later).
    auto merge_lr = [&](Val* av, Val* ac, Val* bv,
                        Val* bc) -> pair<Val*, Val*> {
      Val* a_emp = u.Eq(ac, u.I64(0));
      Val* b_emp = u.Eq(bc, u.I64(0));
      if (!is_dbl_scan) {
        Val* af = u.b.CreateBitCast(av, f64);
        Val* bf = u.b.CreateBitCast(bv, f64);
        Val* ib = u.Sel(ext_is_max, u.Sgt(bv, av), u.Slt(bv, av));
        Val* fb = u.Sel(ext_is_max, u.b.CreateFCmpOGT(bf, af),
                        u.b.CreateFCmpOLT(bf, af));
        Val* take_b =
            u.Or(a_emp, u.And(u.Not(b_emp), u.Sel(ext_is_dbl, fb, ib)));
        return {u.Sel(take_b, bv, av), u.Or(ac, bc)};
      }
      BB* pre = u.b.GetInsertBlock();
      BB* both = u.BB(fn, "ws.mb");
      BB* join = u.BB(fn, "ws.mj");
      Val* one_v = u.Sel(a_emp, bv, av);
      Val* one_c = u.Sel(a_emp, bc, ac);
      CBr(u, u.Or(a_emp, b_emp), join, both);
      SetIP(u, both);
      auto [nb, ok] = EmitInlineSumStep(u, av, bv, BFalse(u));
      require(u.And(get_allow_ts(), ok));
      Val* nc = u.Add(ac, bc);
      BB* both_end = u.b.GetInsertBlock();
      Br(u, join);
      SetIP(u, join);
      Val* rv = u.Phi2(u.i64, one_v, pre, nb, both_end);
      Val* rc = u.Phi2(u.i64, one_c, pre, nc, both_end);
      return {rv, rc};
    };

    auto store_state = [&](Val* wlo, Val* whi, Val* av, Val* ac, Val* ex,
                           Val* fl, Val* bl, Val* bv, Val* bc) {
      if (is_dbl_scan) {
        u.Store(whi, FieldPtr(st, &WindowDoubleState::win_hi));
        if (is_bounded) {
          u.Store(wlo, FieldPtr(st, &WindowDoubleState::win_lo));
          u.Store(fl, FieldPtr(st, &WindowDoubleState::front_len));
          u.Store(bl, FieldPtr(st, &WindowDoubleState::back_len));
          u.Store(bc, FieldPtr(st, &WindowDoubleState::back_cnt));
          u.Store(bv, FieldPtr(st, &WindowDoubleState::back_sum_bits));
        } else {
          u.Store(ac, FieldPtr(st, &WindowDoubleState::cnt));
          u.Store(av, FieldPtr(st, &WindowDoubleState::sum_bits));
          Val* nf = u.Or(u.And(dflags, u.I64(~uint64_t{2})),
                         u.Sel(ex, u.I64(2), u.I64(0)));
          u.Store(nf, FieldPtr(st, &WindowDoubleState::flags));
        }
      } else {
        u.Store(whi, FieldPtr(st, &WindowDabaState::win_hi));
        if (is_bounded) {
          u.Store(wlo, FieldPtr(st, &WindowDabaState::win_lo));
          u.Store(fl, FieldPtr(st, &WindowDabaState::front_len));
          u.Store(bl, FieldPtr(st, &WindowDabaState::back_len));
          u.Store(bc, FieldPtr(st, &WindowDabaState::has_back));
          u.Store(bv, FieldPtr(st, &WindowDabaState::back_bits));
        } else {
          u.Store(ac, FieldPtr(st, &WindowDabaState::has_val));
          u.Store(av, FieldPtr(st, &WindowDabaState::ext_bits));
        }
      }
    };

    if (frame_slot == 0U) {
      // Frame 0: kRowsUnbounded (ROWS UNBOUNDED PRECEDING TO CURRENT ROW).
      const auto r = emit_bitmask_loop(
          fn, rel_lo, rel_hi, out_nulls, u.I64(0),
          {init_a_val, init_a_cnt, init_exact}, "ws.ru",
          [&](Val* rel, const vector<Val*>& s) -> pair<Val*, vector<Val*>> {
            auto [ev, ec] = read_elem(rel);
            auto ns = absorb_prefix(s[0], s[1], s[2], ev, ec);
            auto [bits, nl] = finalize_val(ns[0], ns[1], ns[2]);
            u.StoreAt(u.i64, bits, out_bits, dst_of(rel), alignof(uint64_t),
                      true);
            return {nl, ns};
          });
      store_state(init_wlo, rel_hi, r[0], r[1], r[2], init_flen, init_blen,
                  init_b_val, init_b_cnt);
      Ret(u, u.I64(1));
    } else if (frame_slot == 1U) {
      // Frame 1: kRangeUnbounded (peer-aligned [rel_lo, rel_hi), single
      // do-while so `absorb_prefix` is emitted only once).
      const auto r = emit_bitmask_loop(
          fn, rel_lo, rel_hi, out_nulls, u.I64(0),
          {init_a_val, init_a_cnt, init_exact, rel_lo, u.I64(0), BTrue(u)},
          "ws.rg",
          [&](Val* rel, const vector<Val*>& s) -> pair<Val*, vector<Val*>> {
            BB* pre = u.b.GetInsertBlock();
            BB* phdr = u.BB(fn, "ws.ph");
            BB* pchk = u.BB(fn, "ws.pc");
            BB* pfin = u.BB(fn, "ws.pf");
            BB* join = u.BB(fn, "ws.pj");
            CBr(u, u.Eq(rel, s[3]), phdr, join);
            SetIP(u, phdr);
            auto* pi = u.b.CreatePHI(u.i64, 2);
            auto* pav = u.b.CreatePHI(u.i64, 2);
            auto* pac = u.b.CreatePHI(u.i64, 2);
            auto* pex = u.b.CreatePHI(u.i1, 2);
            pi->addIncoming(rel, pre);
            pav->addIncoming(s[0], pre);
            pac->addIncoming(s[1], pre);
            pex->addIncoming(s[2], pre);
            auto [evp, ecp] = read_elem(pi);
            auto sp = absorb_prefix(pav, pac, pex, evp, ecp);
            Val* pi1 = u.Add(pi, u.I64(1));
            CBr(u, u.Ult(pi1, rel_hi), pchk, pfin);
            SetIP(u, pchk);
            Val* is_start = u.IfElse(
                has_peer, "ws.pm",
                [&]() -> Val* {
                  return EmitLaneNulls(1U, peer_mask, u.Add(peer_base, pi1),
                                       false);
                },
                [&]() -> Val* { return BFalse(u); });
            BB* pchk_end = u.b.GetInsertBlock();
            pi->addIncoming(pi1, pchk_end);
            pav->addIncoming(sp[0], pchk_end);
            pac->addIncoming(sp[1], pchk_end);
            pex->addIncoming(sp[2], pchk_end);
            CBr(u, is_start, pfin, phdr);
            SetIP(u, pfin);
            auto [fbits, fnl] = finalize_val(sp[0], sp[1], sp[2]);
            BB* pfin_end = u.b.GetInsertBlock();
            Br(u, join);
            SetIP(u, join);
            Val* nav = u.Phi2(u.i64, s[0], pre, sp[0], pfin_end);
            Val* nac = u.Phi2(u.i64, s[1], pre, sp[1], pfin_end);
            Val* nex = u.Phi2(u.i1, s[2], pre, sp[2], pfin_end);
            Val* nph = u.Phi2(u.i64, s[3], pre, pi1, pfin_end);
            Val* cb = u.Phi2(u.i64, s[4], pre, fbits, pfin_end);
            Val* cn = u.Phi2(u.i1, s[5], pre, fnl, pfin_end);
            u.StoreAt(u.i64, cb, out_bits, dst_of(rel), alignof(uint64_t),
                      true);
            return {cn, {nav, nac, nex, nph, cb, cn}};
          });
      store_state(init_wlo, rel_hi, r[0], r[1], r[2], init_flen, init_blen,
                  init_b_val, init_b_cnt);
      Ret(u, u.I64(1));
    } else if (frame_slot == 2U) {
      // Frame 2: kWholePartition (accumulate when `win_hi < rel_hi`, emit when
      // `out_bits != nullptr`).
      BB* pre = u.b.GetInsertBlock();
      BB* acc_bb = u.BB(fn, "ws.wa");
      BB* after_acc = u.BB(fn, "ws.wae");
      BB* emit_bb = u.BB(fn, "ws.we");
      BB* done_bb = u.BB(fn, "ws.wd");
      CBr(u, u.Ult(init_whi, rel_hi), acc_bb, after_acc);
      SetIP(u, acc_bb);
      const auto ar = EmitLoopRegion<1U>(
          fn, u.Sel(u.Ult(init_whi, rel_lo), rel_lo, init_whi), rel_hi,
          {init_a_val, init_a_cnt, init_exact}, "ws.wal",
          [&](Val* rel, const auto& s) -> vector<Val*> {
            auto [ev, ec] = read_elem(rel);
            return absorb_prefix(s[0], s[1], s[2], ev, ec);
          },
          /*nuw_step=*/true, /*disable_vec_unroll=*/true);
      BB* acc_end = u.b.GetInsertBlock();
      Br(u, after_acc);
      SetIP(u, after_acc);
      Val* av = u.Phi2(u.i64, init_a_val, pre, ar[0], acc_end);
      Val* ac = u.Phi2(u.i64, init_a_cnt, pre, ar[1], acc_end);
      Val* ex = u.Phi2(u.i1, init_exact, pre, ar[2], acc_end);
      Val* nwhi = u.Phi2(u.i64, init_whi, pre, rel_hi, acc_end);
      store_state(init_wlo, nwhi, av, ac, ex, init_flen, init_blen, init_b_val,
                  init_b_cnt);
      CBr(u, u.b.CreateIsNotNull(out_bits), emit_bb, done_bb);
      SetIP(u, emit_bb);
      auto [fbits, fnl] = finalize_val(av, ac, ex);
      emit_bitmask_loop(
          fn, rel_lo, rel_hi, out_nulls, u.I64(0), {}, "ws.wel",
          [&](Val* rel, const vector<Val*>&) -> pair<Val*, vector<Val*>> {
            u.StoreAt(u.i64, fbits, out_bits, dst_of(rel), alignof(uint64_t),
                      true);
            return {fnl, {}};
          });
      Br(u, done_bb);
      SetIP(u, done_bb);
      Ret(u, u.I64(1));
    } else {
      // Frame 3: kRowsBounded (DABA Two-Stack sliding window over
      // `WindowRingSlot`). Keep the 6 window cursor/stack-top fields in the
      // L1-hot `st` struct across outer iterations and load `start_delta`/
      // `end_delta` on demand instead of pinning 20+ values live in GPRs.
      auto load_slot = [&](Val* arr, Val* idx) -> pair<Val*, Val*> {
        Val* sp = EmitRecord16(u, arr, idx);
        return {DescField(sp, &WindowRingSlot::val),
                DescField(sp, &WindowRingSlot::nn)};
      };
      auto store_slot = [&](Val* arr, Val* idx, Val* v, Val* c) {
        Val* sp = EmitRecord16(u, arr, idx);
        u.Store(v, FieldPtr(sp, &WindowRingSlot::val));
        u.Store(c, FieldPtr(sp, &WindowRingSlot::nn));
      };
      auto ld_st = [&](auto dm, auto em) -> Val* {
        return is_dbl_scan ? DescField(st, dm) : DescField(st, em);
      };
      auto st_st = [&](Val* v, auto dm, auto em) {
        u.Store(v, is_dbl_scan ? FieldPtr(st, dm) : FieldPtr(st, em));
      };
      (void)emit_bitmask_loop(
          fn, rel_lo, rel_hi, out_nulls, u.I64(0), {}, "ws.rb",
          [&](Val* rel, const vector<Val*>&) -> pair<Val*, vector<Val*>> {
            Val* sd = field(&Desc::start_delta);
            Val* ed = field(&Desc::end_delta);
            Val* m_val = field(&Desc::m);
            Val* wlo = clamp_m(u.Add(rel, sd), m_val);
            Val* whi = clamp_m(u.Add(u.Add(rel, ed), u.I64(1)), m_val);
            BB* b_emp = u.BB(fn, "ws.de");
            BB* b_act = u.BB(fn, "ws.da");
            BB* b_j = u.BB(fn, "ws.dj");
            CBr(u, u.Ult(wlo, whi), b_act, b_emp);
            SetIP(u, b_emp);
            Br(u, b_j);
            SetIP(u, b_act);
            Val* prev_lo =
                ld_st(&WindowDoubleState::win_lo, &WindowDabaState::win_lo);
            Val* prev_hi =
                ld_st(&WindowDoubleState::win_hi, &WindowDabaState::win_hi);
            Val* jump = u.Ult(prev_hi, wlo);
            Val* lo0 = u.Sel(jump, wlo, prev_lo);
            Val* hi0 = u.Sel(jump, wlo, prev_hi);
            Val* fl0 = u.Sel(jump, u.I64(0),
                             ld_st(&WindowDoubleState::front_len,
                                   &WindowDabaState::front_len));
            Val* bl0 = u.Sel(jump, u.I64(0),
                             ld_st(&WindowDoubleState::back_len,
                                   &WindowDabaState::back_len));
            Val* bv0 = u.Sel(jump, u.I64(0),
                             ld_st(&WindowDoubleState::back_sum_bits,
                                   &WindowDabaState::back_bits));
            Val* bc0 = u.Sel(jump, u.I64(0),
                             ld_st(&WindowDoubleState::back_cnt,
                                   &WindowDabaState::has_back));
            // Scope `vals`/`nulls`/`back`/`front` and mode flags to their
            // respective conditional `b_act` sub-loops (without keeping
            // `allow_ts` or `back` live across both `ws.push` and `ws.pop`).
            vals = push_v(field(&Desc::vals), in_bases);
            nulls = push_v(field(&Desc::nulls), in_bases);
            Val* push_back = ld_back();
            Val* p_sub = is_dbl_scan ? nullptr : ld_subkind();
            ext_is_dbl =
                is_dbl_scan ? nullptr : u.b.CreateICmpUGE(p_sub, u.I64(2));
            ext_is_max =
                is_dbl_scan ? nullptr : u.Ne(u.And(p_sub, u.I64(1)), u.I64(0));
            const auto pushed = EmitLoopRegion<1U>(
                fn, hi0, whi, {bl0, bv0, bc0}, "ws.push",
                [&](Val* idx, const auto& ps) -> vector<Val*> {
                  auto [ev, ec] = read_elem(idx);
                  if (is_dbl_scan) {
                    Val* ok_fin =
                        u.Or(u.Eq(ec, u.I64(0)),
                             u.And(get_allow_ts(), EmitIsFiniteBits(u, ev)));
                    require(ok_fin);
                  }
                  store_slot(push_back, ps[0], ev, ec);
                  auto [nbv, nbc] = merge_lr(ps[1], ps[2], ev, ec);
                  return {u.Add(ps[0], u.I64(1)), nbv, nbc};
                },
                /*nuw_step=*/true, /*disable_vec_unroll=*/true);
            vals = nullptr;
            nulls = nullptr;
            Val* pop_back = ld_back();
            Val* b_front = ld_front();
            const auto popped = EmitLoopRegion<1U>(
                fn, lo0, wlo, {fl0, pushed[0], pushed[1], pushed[2]}, "ws.pop",
                [&](Val*, const auto& ps) -> vector<Val*> {
                  BB* pp = u.b.GetInsertBlock();
                  BB* flip_h = u.BB(fn, "ws.fh");
                  BB* flip_b = u.BB(fn, "ws.fb");
                  BB* flip_d = u.BB(fn, "ws.fd");
                  CBr(u, u.Eq(ps[0], u.I64(0)), flip_h, flip_d);
                  SetIP(u, flip_h);
                  auto* ffl = u.b.CreatePHI(u.i64, 2);
                  auto* fbl = u.b.CreatePHI(u.i64, 2);
                  ffl->addIncoming(u.I64(0), pp);
                  fbl->addIncoming(ps[1], pp);
                  CBr(u, u.Ne(fbl, u.I64(0)), flip_b, flip_d);
                  SetIP(u, flip_b);
                  Val* fbl1 = u.Sub(fbl, u.I64(1));
                  auto [cv, cc] = load_slot(pop_back, fbl1);
                  BB* fm_go = u.BB(fn, "ws.fmg");
                  BB* fm_j = u.BB(fn, "ws.fmj");
                  BB* fm_pre = u.b.GetInsertBlock();
                  CBr(u, u.Ne(ffl, u.I64(0)), fm_go, fm_j);
                  SetIP(u, fm_go);
                  auto [fv, fc] = load_slot(b_front, u.Sub(ffl, u.I64(1)));
                  auto [mv, mc] = merge_lr(cv, cc, fv, fc);
                  BB* fm_end = u.b.GetInsertBlock();
                  Br(u, fm_j);
                  SetIP(u, fm_j);
                  Val* sv = u.Phi2(u.i64, cv, fm_pre, mv, fm_end);
                  Val* sc = u.Phi2(u.i64, cc, fm_pre, mc, fm_end);
                  store_slot(b_front, ffl, sv, sc);
                  ffl->addIncoming(u.Add(ffl, u.I64(1)), fm_j);
                  fbl->addIncoming(fbl1, fm_j);
                  Br(u, flip_h);
                  SetIP(u, flip_d);
                  Val* nfl = u.Phi2(u.i64, ps[0], pp, ffl, flip_h);
                  Val* nbl = u.Phi2(u.i64, ps[1], pp, u.I64(0), flip_h);
                  Val* nbv = u.Phi2(u.i64, ps[2], pp, u.I64(0), flip_h);
                  Val* nbc = u.Phi2(u.i64, ps[3], pp, u.I64(0), flip_h);
                  return {u.Sub(nfl, u.I64(1)), nbl, nbv, nbc};
                },
                /*nuw_step=*/true, /*disable_vec_unroll=*/true);
            st_st(wlo, &WindowDoubleState::win_lo, &WindowDabaState::win_lo);
            st_st(whi, &WindowDoubleState::win_hi, &WindowDabaState::win_hi);
            st_st(popped[0], &WindowDoubleState::front_len,
                  &WindowDabaState::front_len);
            st_st(popped[1], &WindowDoubleState::back_len,
                  &WindowDabaState::back_len);
            st_st(popped[2], &WindowDoubleState::back_sum_bits,
                  &WindowDabaState::back_bits);
            st_st(popped[3], &WindowDoubleState::back_cnt,
                  &WindowDabaState::has_back);
            BB* qp = u.b.GetInsertBlock();
            BB* qf = u.BB(fn, "ws.qf");
            BB* qj = u.BB(fn, "ws.qj");
            CBr(u, u.Ne(popped[0], u.I64(0)), qf, qj);
            SetIP(u, qf);
            auto [fv, fc] = load_slot(b_front, u.Sub(popped[0], u.I64(1)));
            auto [mv, mc] = merge_lr(fv, fc, popped[2], popped[3]);
            BB* qf_end = u.b.GetInsertBlock();
            Br(u, qj);
            SetIP(u, qj);
            allow_ts = nullptr;
            ext_is_dbl = nullptr;
            ext_is_max = nullptr;
            Val* qv = u.Phi2(u.i64, popped[2], qp, mv, qf_end);
            Val* qc = u.Phi2(u.i64, popped[3], qp, mc, qf_end);
            auto [abits, anl] = finalize_val(qv, qc, BFalse(u));
            BB* b_act_end = u.b.GetInsertBlock();
            Br(u, b_j);
            SetIP(u, b_j);
            Val* bits = u.Phi2(u.i64, u.I64(0), b_emp, abits, b_act_end);
            Val* nl = u.Phi2(u.i1, BTrue(u), b_emp, anl, b_act_end);
            u.StoreAt(u.i64, bits, ld_out_bits(), dst_of(rel),
                      alignof(uint64_t), true);
            return {nl, {}};
          });
      Ret(u, u.I64(1));
    }

    if (needs_bail) {
      SetIP(u, bail);
      Ret(u, u.I64(0));
    }
    if (tier != jit_detail::JitCompileTier::kTierD) {
      if (is_dbl_scan) {
        TagDisjointMemOps(fn, "tinylamb.win_double",
                          {{"desc", {darg}},
                           {"state", {st}},
                           {"exact", {exact_ptr}},
                           {"in", in_bases},
                           {"front", front_bases},
                           {"back", back_bases},
                           {"out_bits", out_bits_bases},
                           {"out_nulls", {out_nulls}}},
                          /*exact_call_group=*/size_t{2});
      } else {
        TagDisjointMemOps(fn, "tinylamb.win_daba",
                          {{"desc", {darg}},
                           {"state", {st}},
                           {"in", std::move(in_bases)},
                           {"front", std::move(front_bases)},
                           {"back", std::move(back_bases)},
                           {"out_bits", std::move(out_bits_bases)},
                           {"out_nulls", {out_nulls}}});
      }
    }
    return true;
  }

  if (kernel != kFixedRows) return false;
  // tinylamb_win_rows_invertible(desc, state) -> 1 ok / 0 bail: columnar O(1)
  // add/sub over arbitrary fixed ROWS frames in exact `i128` (no ring buffer or
  // row-pointer chasing), writing chunk-local Word64 `out_nulls`.
  using Desc = WinFixedRowsDesc;
  using State = WindowFixedRowsState;
  LFn* fn =
      OpenDescFn(u.i64, kWinFixedRowsSym, sizeof(Desc), tier, sizeof(State));
  Val* darg = fn->getArg(0);
  auto field = [&](auto Desc::* m) { return DescField(darg, m); };
  Val* st = fn->getArg(1);
  Val* vals = field(&Desc::vals);
  Val* nulls = field(&Desc::nulls);
  Val* order_p = field(&Desc::order_p);
  Val* out_bits = field(&Desc::out_bits);
  Val* out_nulls = field(&Desc::out_nulls);
  Val* m = field(&Desc::m);
  Val* rel_lo = field(&Desc::rel_lo);
  Val* rel_hi = field(&Desc::rel_hi);
  Val* start_delta = field(&Desc::start_delta);
  Val* end_delta = field(&Desc::end_delta);
  Val* kind = field(&Desc::kind);  // 0: COUNT, 1: SUM, 2: AVG
  Val* reads_value = u.Ne(kind, u.I64(0));
  Val* has_order = u.b.CreateIsNotNull(order_p);
  BB* bail = u.BB(fn, "wrr.bail");
  auto require = [&](Val* ok) {
    BB* next = u.BB(fn, "wrr.ok");
    CBr(u, ok, next, bail, u.LikelyWeights());
    SetIP(u, next);
  };
  auto clamp_m = [&](Val* x) -> Val* {
    Val* z = u.Sel(u.Slt(x, u.I64(0)), u.I64(0), x);
    return u.Sel(u.Sgt(z, m), m, z);
  };
  auto read_col = [&](Val* idx) -> pair<Val*, Val*> {
    Val* valid = u.Not(EmitLaneNulls(1U, nulls, idx, /*maybe_absent=*/true));
    Val* v = u.IfElse(
        u.And(reads_value, valid), "wrr.lv",
        [&]() -> Val* {
          return u.LoadAt(u.i64, vals, idx, alignof(uint64_t), true);
        },
        [&]() -> Val* { return u.I64(0); });
    return {valid, v};
  };
  Val* sum0 = u.Or(
      u.b.CreateZExt(DescField(st, &State::sum_lo), u.i128),
      u.b.CreateShl(u.b.CreateZExt(DescField(st, &State::sum_hi), u.i128), 64));
  const auto res = emit_bitmask_loop(
      fn, rel_lo, rel_hi, out_nulls, u.I64(0),
      {DescField(st, &State::win_lo), DescField(st, &State::win_hi),
       DescField(st, &State::cnt), sum0},
      "wrr", [&](Val* rel, const vector<Val*>& s) -> pair<Val*, vector<Val*>> {
        Val* wlo = clamp_m(u.Add(rel, start_delta));
        Val* whi = clamp_m(u.Add(u.Add(rel, end_delta), u.I64(1)));
        BB* b_emp = u.BB(fn, "wrr.e");
        BB* b_act = u.BB(fn, "wrr.a");
        BB* b_j = u.BB(fn, "wrr.j");
        CBr(u, u.Ult(wlo, whi), b_act, b_emp);
        SetIP(u, b_emp);
        Br(u, b_j);
        SetIP(u, b_act);
        Val* jump = u.Ult(s[1], wlo);
        Val* lo0 = u.Sel(jump, wlo, s[0]);
        Val* hi0 = u.Sel(jump, wlo, s[1]);
        Val* cnt0 = u.Sel(jump, u.I64(0), s[2]);
        Val* sm0 = u.Sel(jump, llvm::ConstantInt::get(u.i128, 0), s[3]);
        const auto after_add = EmitLoopRegion<1U>(
            fn, hi0, whi, {cnt0, sm0}, "wrr.add",
            [&](Val* idx, const auto& a) -> vector<Val*> {
              auto [valid, v] = read_col(idx);
              return {u.Add(a[0], u.Z64(valid)),
                      u.Add(a[1], u.b.CreateSExt(v, u.i128))};
            },
            /*nuw_step=*/true, /*disable_vec_unroll=*/true);
        const auto after_sub = EmitLoopRegion<1U>(
            fn, lo0, wlo, after_add, "wrr.sub",
            [&](Val* idx, const auto& a) -> vector<Val*> {
              auto [valid, v] = read_col(idx);
              return {u.Sub(a[0], u.Z64(valid)),
                      u.Sub(a[1], u.b.CreateSExt(v, u.i128))};
            },
            /*nuw_step=*/true, /*disable_vec_unroll=*/true);
        Val* acnt = after_sub[0];
        Val* asum = after_sub[1];
        Val* anull = u.And(reads_value, u.Eq(acnt, u.I64(0)));
        Val* abits = u.IfElse(
            u.Or(anull, u.Not(reads_value)), "wrr.agg",
            [&]() -> Val* { return u.Sel(anull, u.I64(0), acnt); },
            [&]() -> Val* {
              Val* sum64 = u.b.CreateTrunc(asum, u.i64);
              return u.IfElse(
                  u.Eq(kind, u.I64(1)), "wrr.sm",
                  [&]() -> Val* {
                    require(u.Eq(u.b.CreateSExt(sum64, u.i128), asum));
                    return sum64;
                  },
                  [&]() -> Val* {
                    const auto limit = [&](int64_t v) {
                      return llvm::ConstantInt::getSigned(u.i128, v);
                    };
                    require(u.And(
                        u.b.CreateICmpSGE(asum, limit(-(int64_t{1} << 53))),
                        u.b.CreateICmpSLE(asum, limit(int64_t{1} << 53))));
                    Ty* f64 = u.b.getDoubleTy();
                    return u.b.CreateBitCast(
                        u.b.CreateFDiv(u.b.CreateSIToFP(sum64, f64),
                                       u.b.CreateSIToFP(acnt, f64)),
                        u.i64);
                  });
            });
        BB* b_act_end = u.b.GetInsertBlock();
        Br(u, b_j);
        SetIP(u, b_j);
        Val* bits = u.Phi2(u.i64, u.I64(0), b_emp, abits, b_act_end);
        Val* nl = u.Phi2(u.i1, reads_value, b_emp, anull, b_act_end);
        Val* nlo = u.Phi2(u.i64, s[0], b_emp, wlo, b_act_end);
        Val* nhi = u.Phi2(u.i64, s[1], b_emp, whi, b_act_end);
        Val* ncnt = u.Phi2(u.i64, s[2], b_emp, acnt, b_act_end);
        Val* nsum = u.Phi2(u.i128, s[3], b_emp, asum, b_act_end);
        Val* dst = u.IfElse(
            has_order, "wrr.o",
            [&]() -> Val* { return order_at(order_p, rel); },
            [&]() -> Val* { return rel; });
        u.StoreAt(u.i64, bits, out_bits, dst, alignof(uint64_t), true);
        return {nl, {nlo, nhi, ncnt, nsum}};
      });
  u.Store(res[0], FieldPtr(st, &State::win_lo));
  u.Store(res[1], FieldPtr(st, &State::win_hi));
  u.Store(res[2], FieldPtr(st, &State::cnt));
  u.Store(u.b.CreateTrunc(res[3], u.i64), FieldPtr(st, &State::sum_lo));
  u.Store(u.b.CreateTrunc(u.b.CreateLShr(res[3], 64), u.i64),
          FieldPtr(st, &State::sum_hi));
  Ret(u, u.I64(1));
  SetIP(u, bail);
  Ret(u, u.I64(0));
  if (tier != jit_detail::JitCompileTier::kTierD) {
    TagDisjointMemOps(fn, "tinylamb.win_rows",
                      {{"desc", {darg}},
                       {"state", {st}},
                       {"in", {vals, nulls, order_p}},
                       {"out_bits", {out_bits}},
                       {"out_nulls", {out_nulls}}});
  }
  return true;
}

}  // namespace jit_detail
std::optional<JitWindowStage> JitWindowStage::Acquire() noexcept {
  if (!JitInt64Kernels::Available() || jit_detail::IsJitProcessExiting()) {
    return std::nullopt;
  }
  return JitWindowStage(Tag{});
}

#else
std::optional<JitWindowStage> JitWindowStage::Acquire() noexcept {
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
      const WinBoundaryDesc desc{keys,
                                 order,
                                 static_cast<uint64_t>(n),
                                 static_cast<uint64_t>(stride),
                                 static_cast<uint64_t>(cmp_width),
                                 out_mask};
      CallJit(boundary, &desc);
      return;
    }
  }
#endif
  if (n <= 64U) {
    std::array<uint8_t, 64> tmp{};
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
    const uint64_t mf = static_cast<uint64_t>(mode) |
                        (first_preinit ? uint64_t{256} : uint64_t{0});
    const WinRankDesc desc{order,
                           part_mask,
                           peer_mask,
                           static_cast<uint64_t>(lo),
                           static_cast<uint64_t>(hi),
                           mf,
                           out_ints};
    CallJit(rank, &desc, static_cast<void*>(state));
    return;
  }
#endif
  auto bit = [](const uint64_t* bm, size_t i) noexcept {
    return bm != nullptr && ((bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL;
  };
  if (lo == 0U && hi <= 64U) {
    bool small_ord = true;
    for (size_t i = 0; i < hi; ++i) small_ord &= (order[i] < 64U);
    if (small_ord) {
      std::array<uint8_t, 64> tp{}, tpe{}, tn{};
      for (size_t i = 0; i < hi; ++i) {
        tp[i] = bit(part_mask, i) ? 1U : 0U;
        tpe[i] = bit(peer_mask, i) ? 1U : 0U;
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
    const bool is_part = fresh && bit(part_mask, i);
    const bool is_peer = fresh && bit(peer_mask, i);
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
    const WinNavDesc desc{row_ptrs,
                          order,
                          static_cast<uint64_t>(col_off),
                          static_cast<uint64_t>(null_bit_idx),
                          static_cast<uint64_t>(base),
                          static_cast<uint64_t>(part_end),
                          static_cast<uint64_t>(lo),
                          static_cast<uint64_t>(hi),
                          static_cast<uint64_t>(nav_offset),
                          fl,
                          default_bits,
                          out_bits,
                          out_nulls};
    CallJit(nav, &desc);
    return;
  }
#endif
  if (lo == 0U && hi <= 64U) {
    bool small_ord = true;
    for (size_t i = 0; i < hi; ++i) small_ord &= (order[i] < 64U);
    if (small_ord) {
      std::array<uint8_t, 64> tn{};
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
#ifdef TINYLAMB_HAS_LLVM
  if (static_cast<uint64_t>(kind) <= 2ULL) {
    CompiledModPtr pin;
    if (auto fixed_rows = reinterpret_cast<DescStateRetFn>(
            AcquireWindowKernel(Kernel::kFixedRows, &pin))) {
      pin->RecordExecution(rel_hi - rel_lo);
      const WinFixedRowsDesc desc{vals,
                                  nulls,
                                  order_p,
                                  out_bits,
                                  out_nulls,
                                  static_cast<uint64_t>(m),
                                  static_cast<uint64_t>(rel_lo),
                                  static_cast<uint64_t>(rel_hi),
                                  sd,
                                  ed,
                                  static_cast<uint64_t>(kind)};
      return CallJit(fixed_rows, &desc, static_cast<void*>(state)) != 0ULL;
    }
  }
#endif
  const bool reads_val = kind != WindowFixedRowsKind::kCountCol;
  auto valid_at = [&](size_t idx) noexcept {
    return nulls == nullptr ||
           ((nulls[idx >> 6U] >> (idx & 63U)) & 1ULL) == 0ULL;
  };
  auto clamp_m = [&](int64_t x) noexcept -> size_t {
    return x <= 0 ? 0U
                  : (x >= static_cast<int64_t>(m) ? m : static_cast<size_t>(x));
  };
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
          bits = static_cast<uint64_t>(cnt);
        } else if (!nl) {
          if (kind == WindowFixedRowsKind::kSumInt) {
            if (sum < INT64_MIN || sum > INT64_MAX) return false;
            bits = static_cast<uint64_t>(static_cast<int64_t>(sum));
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
  state->sum_lo = static_cast<uint64_t>(usum);
  state->sum_hi = static_cast<uint64_t>(usum >> 64U);
  return true;
}

bool JitWindowStage::EvalDoubleScan(
    WindowFrameMode frame, bool is_avg, const uint64_t* vals,
    const uint64_t* nulls, const uint32_t* order_p, const uint64_t* peer_mask,
    size_t peer_base, size_t m, int64_t start_delta, int64_t end_delta,
    size_t rel_lo, size_t rel_hi, WindowRingSlot* front, WindowRingSlot* back,
    WindowDoubleState* state, uint64_t* out_bits, uint64_t* out_nulls,
    bool* out_oom) const noexcept {
  if (out_oom != nullptr) *out_oom = false;
  if (rel_lo >= rel_hi || vals == nullptr || state == nullptr ||
      m > UINT32_MAX) {
    return true;
  }
  if (frame != WindowFrameMode::kWholePartition &&
      (out_bits == nullptr || out_nulls == nullptr)) {
    return false;
  }
  if (out_bits != nullptr && out_nulls == nullptr) return false;
  if (frame != WindowFrameMode::kRowsBounded && state->exact_sum == nullptr) {
    return false;
  }
  if (frame == WindowFrameMode::kRowsBounded &&
      (front == nullptr || back == nullptr)) {
    return false;
  }
  if (!ExactF64Sum::CanUseTwoSum()) state->flags &= ~uint64_t{1};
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
          static_cast<uint8_t>(4U + static_cast<uint8_t>(eff)), &pin))) {
    pin->RecordExecution(rel_hi - rel_lo);
    const uint64_t mf =
        static_cast<uint64_t>(eff) | (is_avg ? uint64_t{4} : uint64_t{0});
    const WinScanDesc desc{vals,
                           nulls,
                           order_p,
                           peer_mask,
                           front,
                           back,
                           out_bits,
                           out_nulls,
                           static_cast<uint64_t>(peer_base),
                           static_cast<uint64_t>(m),
                           static_cast<uint64_t>(rel_lo),
                           static_cast<uint64_t>(rel_hi),
                           sd,
                           ed,
                           mf};
    const uint64_t rc = CallJit(scan, &desc, static_cast<void*>(state));
    if (rc == UINT64_MAX) {
      if (out_oom != nullptr) *out_oom = true;
      return false;
    }
    return rc != 0ULL;
  }
#endif
  auto bm_get = [](const uint64_t* bm, size_t i) noexcept {
    return bm != nullptr && ((bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL;
  };
  auto clamp_m = [&](int64_t x) noexcept -> size_t {
    return x <= 0 ? 0U
                  : (x >= static_cast<int64_t>(m) ? m : static_cast<size_t>(x));
  };
  auto* exact = static_cast<ExactF64Sum*>(state->exact_sum);
  const bool allow_ts = (state->flags & 1ULL) != 0ULL;
  bool is_exact = (state->flags & 2ULL) != 0ULL;
  uint64_t cnt = state->cnt;
  uint64_t sum_bits = state->sum_bits;
  auto absorb = [&](size_t idx) noexcept -> bool {
    if (bm_get(nulls, idx)) return true;
    const uint64_t xb = vals[idx];
    if (is_exact) {
      if (!ExactF64Sum::TryAddBits(exact, xb, 1)) {
        if (out_oom != nullptr) *out_oom = true;
        return false;
      }
      ++cnt;
      return true;
    }
    const double x = std::bit_cast<double>(xb);
    double nb = 0.0;
    const bool ok =
        allow_ts && (cnt == 0 ? std::isfinite(x)
                              : ExactF64Sum::TryInlineAdd(
                                    std::bit_cast<double>(sum_bits), x, &nb));
    if (ok) {
      sum_bits = cnt == 0 ? xb : std::bit_cast<uint64_t>(nb);
      ++cnt;
      return true;
    }
    if (cnt > 0 && !ExactF64Sum::TryAddBits(exact, sum_bits, 1)) {
      if (out_oom != nullptr) *out_oom = true;
      return false;
    }
    if (!ExactF64Sum::TryAddBits(exact, xb, 1)) {
      if (out_oom != nullptr) *out_oom = true;
      return false;
    }
    sum_bits = 0;
    is_exact = true;
    ++cnt;
    return true;
  };
  auto fin = [&](uint64_t sb, uint64_t c, bool ex) noexcept -> uint64_t {
    if (c == 0) return 0ULL;
    const double s = ex ? exact->Round() : std::bit_cast<double>(sb);
    return std::bit_cast<uint64_t>(is_avg ? (s / static_cast<double>(c)) : s);
  };
  auto write_row = [&](size_t rel, uint64_t b) noexcept {
    out_bits[order_p != nullptr ? order_p[rel] : rel] = b;
  };
  const size_t count = rel_hi - rel_lo;
  if (eff == WindowFrameMode::kWholePartition) {
    if (state->win_hi < rel_hi) {
      for (size_t i = std::max(rel_lo, static_cast<size_t>(state->win_hi));
           i < rel_hi; ++i) {
        if (!absorb(i)) return false;
      }
      state->win_hi = rel_hi;
    }
    state->cnt = cnt;
    state->sum_bits = sum_bits;
    state->flags = (state->flags & ~uint64_t{2}) | (is_exact ? 2ULL : 0ULL);
    if (out_bits != nullptr) {
      const uint64_t fb = fin(sum_bits, cnt, is_exact);
      const bool nl = cnt == 0;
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
          if (!absorb(rel)) return false;
          cb = fin(sum_bits, cnt, is_exact);
          cn = cnt == 0;
        } else if (rel == peer_hi) {
          if (!absorb(rel)) return false;
          size_t p = rel + 1U;
          while (p < rel_hi && !bm_get(peer_mask, peer_base + p)) {
            if (!absorb(p)) return false;
            ++p;
          }
          peer_hi = p;
          cb = fin(sum_bits, cnt, is_exact);
          cn = cnt == 0;
        }
        write_row(rel, cb);
        if (cn) nw |= (uint64_t{1} << b);
      }
      out_nulls[wb >> 6U] = nw;
    }
    state->win_hi = rel_hi;
    state->cnt = cnt;
    state->sum_bits = sum_bits;
    state->flags = (state->flags & ~uint64_t{2}) | (is_exact ? 2ULL : 0ULL);
    return true;
  }
  if (!allow_ts) return false;
  auto merge_ts = [&](uint64_t av, uint64_t ac, uint64_t bv, uint64_t bc,
                      uint64_t* ov, uint64_t* oc) noexcept -> bool {
    if (ac == 0) {
      *ov = bv;
      *oc = bc;
      return true;
    }
    if (bc == 0) {
      *ov = av;
      *oc = ac;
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
  };
  size_t clo = static_cast<size_t>(state->win_lo);
  size_t chi = static_cast<size_t>(state->win_hi);
  size_t fl = static_cast<size_t>(state->front_len);
  size_t bl = static_cast<size_t>(state->back_len);
  uint64_t bv = state->back_sum_bits;
  uint64_t bc = state->back_cnt;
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
        const uint64_t ec = bm_get(nulls, chi) ? 0ULL : 1ULL;
        const uint64_t ev = ec ? vals[chi] : 0ULL;
        if (ec && !std::isfinite(std::bit_cast<double>(ev))) return false;
        back[bl++] = {static_cast<int64_t>(ev), ec};
        if (!merge_ts(bv, bc, ev, ec, &bv, &bc)) return false;
        ++chi;
      }
      while (clo < wlo) {
        if (fl == 0) {
          while (bl > 0) {
            const WindowRingSlot cur = back[--bl];
            uint64_t sv = static_cast<uint64_t>(cur.val);
            uint64_t sc = cur.nn;
            if (fl > 0 &&
                !merge_ts(sv, sc, static_cast<uint64_t>(front[fl - 1U].val),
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
      uint64_t qv = bv;
      uint64_t qc = bc;
      if (fl > 0 && !merge_ts(static_cast<uint64_t>(front[fl - 1U].val),
                              front[fl - 1U].nn, bv, bc, &qv, &qc)) {
        return false;
      }
      write_row(rel, fin(qv, qc, false));
      if (qc == 0) nw |= (uint64_t{1} << b);
    }
    out_nulls[wb >> 6U] = nw;
  }
  state->win_lo = clo;
  state->win_hi = chi;
  state->front_len = fl;
  state->back_len = bl;
  state->back_sum_bits = bv;
  state->back_cnt = bc;
  return true;
}

bool JitWindowStage::EvalDabaExtremum(
    WindowExtremumKind kind, WindowFrameMode frame, const uint64_t* vals,
    const uint64_t* nulls, const uint32_t* order_p, const uint64_t* peer_mask,
    size_t peer_base, size_t m, int64_t start_delta, int64_t end_delta,
    size_t rel_lo, size_t rel_hi, WindowRingSlot* front, WindowRingSlot* back,
    WindowDabaState* state, uint64_t* out_bits,
    uint64_t* out_nulls) const noexcept {
  if (rel_lo >= rel_hi || vals == nullptr || state == nullptr ||
      m > UINT32_MAX) {
    return true;
  }
  if (frame != WindowFrameMode::kWholePartition &&
      (out_bits == nullptr || out_nulls == nullptr)) {
    return false;
  }
  if (out_bits != nullptr && out_nulls == nullptr) return false;
  if (frame == WindowFrameMode::kRowsBounded &&
      (front == nullptr || back == nullptr)) {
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
  if (auto daba = reinterpret_cast<DescStateRetFn>(AcquireWindowKernelSlot(
          static_cast<uint8_t>(8U + static_cast<uint8_t>(eff)), &pin))) {
    pin->RecordExecution(rel_hi - rel_lo);
    const uint64_t mf =
        static_cast<uint64_t>(eff) | (static_cast<uint64_t>(kind) << 2U);
    const WinScanDesc desc{vals,
                           nulls,
                           order_p,
                           peer_mask,
                           front,
                           back,
                           out_bits,
                           out_nulls,
                           static_cast<uint64_t>(peer_base),
                           static_cast<uint64_t>(m),
                           static_cast<uint64_t>(rel_lo),
                           static_cast<uint64_t>(rel_hi),
                           sd,
                           ed,
                           mf};
    return CallJit(daba, &desc, static_cast<void*>(state)) != 0ULL;
  }
#endif
  const bool is_dbl = static_cast<uint8_t>(kind) >= 2U;
  const bool is_max = (static_cast<uint8_t>(kind) & 1U) != 0U;
  auto bm_get = [](const uint64_t* bm, size_t i) noexcept {
    return bm != nullptr && ((bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL;
  };
  auto clamp_m = [&](int64_t x) noexcept -> size_t {
    return x <= 0 ? 0U
                  : (x >= static_cast<int64_t>(m) ? m : static_cast<size_t>(x));
  };
  auto merge = [&](uint64_t av, uint64_t ac, uint64_t bv, uint64_t bc,
                   uint64_t* ov, uint64_t* oc) noexcept {
    if (ac == 0) {
      *ov = bv;
      *oc = bc;
      return;
    }
    if (bc == 0) {
      *ov = av;
      *oc = ac;
      return;
    }
    bool take_b = false;
    if (is_dbl) {
      const double af = std::bit_cast<double>(av);
      const double bf = std::bit_cast<double>(bv);
      take_b = is_max ? (bf > af) : (bf < af);
    } else {
      const auto ai = static_cast<int64_t>(av);
      const auto bi = static_cast<int64_t>(bv);
      take_b = is_max ? (bi > ai) : (bi < ai);
    }
    *ov = take_b ? bv : av;
    *oc = 1;
  };
  auto read_el = [&](size_t idx, uint64_t* ev, uint64_t* ec) noexcept -> bool {
    if (bm_get(nulls, idx)) {
      *ev = 0;
      *ec = 0;
      return true;
    }
    *ev = vals[idx];
    if (is_dbl && std::isnan(std::bit_cast<double>(*ev))) return false;
    *ec = 1;
    return true;
  };
  auto write_row = [&](size_t rel, uint64_t b) noexcept {
    out_bits[order_p != nullptr ? order_p[rel] : rel] = b;
  };
  const size_t count = rel_hi - rel_lo;
  uint64_t av = state->ext_bits;
  uint64_t ac = state->has_val;
  if (eff == WindowFrameMode::kWholePartition) {
    if (state->win_hi < rel_hi) {
      for (size_t i = std::max(rel_lo, static_cast<size_t>(state->win_hi));
           i < rel_hi; ++i) {
        uint64_t ev = 0, ec = 0;
        if (!read_el(i, &ev, &ec)) return false;
        merge(av, ac, ev, ec, &av, &ac);
      }
      state->win_hi = rel_hi;
    }
    state->ext_bits = av;
    state->has_val = ac;
    if (out_bits != nullptr) {
      const uint64_t fb = ac ? av : 0ULL;
      for (size_t wb = 0; wb < count; wb += 64U) {
        const size_t wlen = std::min<size_t>(64U, count - wb);
        for (size_t b = 0; b < wlen; ++b) write_row(rel_lo + wb + b, fb);
        out_nulls[wb >> 6U] =
            ac == 0
                ? (wlen == 64U ? ~uint64_t{0} : ((uint64_t{1} << wlen) - 1ULL))
                : 0ULL;
      }
    }
    return true;
  }
  if (eff == WindowFrameMode::kRowsUnbounded ||
      eff == WindowFrameMode::kRangeUnbounded) {
    size_t peer_hi = rel_lo;
    for (size_t wb = 0; wb < count; wb += 64U) {
      const size_t wlen = std::min<size_t>(64U, count - wb);
      uint64_t nw = 0;
      for (size_t b = 0; b < wlen; ++b) {
        const size_t rel = rel_lo + wb + b;
        if (eff == WindowFrameMode::kRowsUnbounded) {
          uint64_t ev = 0, ec = 0;
          if (!read_el(rel, &ev, &ec)) return false;
          merge(av, ac, ev, ec, &av, &ac);
        } else if (rel == peer_hi) {
          uint64_t ev = 0, ec = 0;
          if (!read_el(rel, &ev, &ec)) return false;
          merge(av, ac, ev, ec, &av, &ac);
          size_t p = rel + 1U;
          while (p < rel_hi && !bm_get(peer_mask, peer_base + p)) {
            if (!read_el(p, &ev, &ec)) return false;
            merge(av, ac, ev, ec, &av, &ac);
            ++p;
          }
          peer_hi = p;
        }
        write_row(rel, ac ? av : 0ULL);
        if (ac == 0) nw |= (uint64_t{1} << b);
      }
      out_nulls[wb >> 6U] = nw;
    }
    state->win_hi = rel_hi;
    state->ext_bits = av;
    state->has_val = ac;
    return true;
  }
  size_t clo = static_cast<size_t>(state->win_lo);
  size_t chi = static_cast<size_t>(state->win_hi);
  size_t fl = static_cast<size_t>(state->front_len);
  size_t bl = static_cast<size_t>(state->back_len);
  uint64_t bv = state->back_bits;
  uint64_t bc = state->has_back;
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
        if (!read_el(chi, &ev, &ec)) return false;
        back[bl++] = {static_cast<int64_t>(ev), ec};
        merge(bv, bc, ev, ec, &bv, &bc);
        ++chi;
      }
      while (clo < wlo) {
        if (fl == 0) {
          while (bl > 0) {
            const WindowRingSlot cur = back[--bl];
            uint64_t sv = static_cast<uint64_t>(cur.val);
            uint64_t sc = cur.nn;
            if (fl > 0) {
              merge(sv, sc, static_cast<uint64_t>(front[fl - 1U].val),
                    front[fl - 1U].nn, &sv, &sc);
            }
            front[fl++] = {static_cast<int64_t>(sv), sc};
          }
          bv = bc = 0;
        }
        --fl;
        ++clo;
      }
      uint64_t qv = bv;
      uint64_t qc = bc;
      if (fl > 0) {
        merge(static_cast<uint64_t>(front[fl - 1U].val), front[fl - 1U].nn, bv,
              bc, &qv, &qc);
      }
      write_row(rel, qc ? qv : 0ULL);
      if (qc == 0) nw |= (uint64_t{1} << b);
    }
    out_nulls[wb >> 6U] = nw;
  }
  state->win_lo = clo;
  state->win_hi = chi;
  state->front_len = fl;
  state->back_len = bl;
  state->back_bits = bv;
  state->has_back = bc;
  return true;
}

}  // namespace tinylamb

#ifdef __clang__
#pragma clang diagnostic pop
#endif
