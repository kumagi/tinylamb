/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/tier_c0.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "common/constants.hpp"
#include "common/platform/endian.hpp"
#include "common/query_grant.hpp"
#include "expression/column_value.hpp"
#include "expression/constant_value.hpp"
#include "expression/evaluation_context.hpp"
#include "expression/function_call_expression.hpp"
#include "expression/in_expression.hpp"
#include "expression/jit.hpp"
#include "expression/lamb_stage_arena.hpp"
#include "expression/numeric_cast.hpp"
#include "expression/phys_type.hpp"
#include "expression/selection_vector.hpp"
#include "expression/stage_opt.hpp"
#include "expression/stage_program.hpp"
#include "expression/tile_view.hpp"
#include "table/fastlanes_bitpack.hpp"
#include "type/collation.hpp"
#include "type/date.hpp"
#include "type/numeric.hpp"
#include "type/value.hpp"

namespace tinylamb {
namespace {

using Kind = LambScalar::Kind;
using Inst = LambScalar::Inst;
using MaskOp = LambScalar::MaskOp;
using DK = LambScalar::DerivedKind;
using BO = BinaryOperation;
using UO = UnaryOperation;
using SF = ScalarFunctionId;
using VT = ValueType;

constexpr std::array<size_t, 8> kLengths = {0, 1, 7, 63, 64, 65, 129, 1025};

size_t NullWords(size_t n) { return (n + 63U) / 64U; }

bool GetBit(const uint64_t* bm, size_t i) {
  return ((bm[i >> 6U] >> (i & 63U)) & 1ULL) != 0ULL;
}

void SetBit(std::vector<uint64_t>& bm, size_t i) {
  bm[i >> 6U] |= (uint64_t{1} << (i & 63U));
}

StringSlice MakeSlice(std::string_view sv) {
  return sv.size() <= StringSlice::kInlineLimit
             ? StringSlice::MakeInline(sv)
             : StringSlice::MakePointer(sv.data(),
                                        static_cast<uint32_t>(sv.size()));
}

std::vector<int64_t> MakeTextFrame(std::string_view text,
                                   uint32_t num_derived = 0) {
  const size_t header = 1U + static_cast<size_t>(num_derived) * 2U;
  const size_t payload_words = (text.size() + 7U) / 8U;
  std::vector<int64_t> words(header + 1U + payload_words, 0);
  words[0] = static_cast<int64_t>(header);
  words[header] = static_cast<int64_t>(text.size());
  if (!text.empty()) {
    std::memcpy(words.data() + header + 1U, text.data(), text.size());
  }
  return words;
}

std::vector<int64_t> MakeNumericFrame(int64_t hi, uint64_t lo, int64_t scale) {
  return {1, hi, std::bit_cast<int64_t>(lo), scale};
}

void ExpectAlignedAndZeroTail(const void* ptr, size_t payload_bytes) {
  ASSERT_NE(ptr, nullptr);
  EXPECT_EQ(reinterpret_cast<uintptr_t>(ptr) % kTileAlignBytes, 0U);
  const auto* tail = static_cast<const uint8_t*>(ptr) + payload_bytes;
  for (size_t i = 0; i < kTileTailPadBytes; ++i) {
    EXPECT_EQ(tail[i], 0U) << "non-zero tail byte at offset " << i;
  }
}

void ExpectL22Tile(const TileView& tile) {
  ASSERT_TRUE(tile.Valid());
  for (size_t c = 0; c < tile.ColumnCount(); ++c) {
    SCOPED_TRACE(c);
    const TileColumnView& col = tile.Col(c);
    EXPECT_EQ(col.null_bm == nullptr, col.null_count == 0U);
    if (col.phys_type.IsTrivial()) {
      EXPECT_GE(col.repr.alignment, kTileAlignBytes);
      EXPECT_GE(col.repr.tail_padding_bytes, kTileTailPadBytes);
    } else {
      EXPECT_GE(col.repr.alignment, kTileAlignBytes);
      EXPECT_EQ(col.repr.tail_padding_bytes, 0U);
    }
    EXPECT_TRUE(col.repr.slice_zero_padded);
    if (col.phys_rows > 0U && col.data != nullptr) {
      EXPECT_EQ(reinterpret_cast<uintptr_t>(col.data) % kTileAlignBytes, 0U);
      if (col.phys_type.IsTrivial()) {
        size_t payload_bytes = 0;
        switch (col.encoding) {
          case TileEncoding::kFlat:
            payload_bytes = static_cast<size_t>(col.phys_rows) *
                            col.phys_type.ElementBytes();
            break;
          case TileEncoding::kConst:
            payload_bytes = col.phys_type.ElementBytes();
            break;
          case TileEncoding::kDict:
            payload_bytes =
                static_cast<size_t>(col.phys_rows) * col.meta.dict.code_bytes;
            if (col.meta.dict.values != nullptr &&
                col.meta.dict.dict_size > 0U) {
              ExpectAlignedAndZeroTail(
                  col.meta.dict.values,
                  static_cast<size_t>(col.meta.dict.dict_size) *
                      col.phys_type.ElementBytes());
            }
            break;
          case TileEncoding::kRle:
            payload_bytes = static_cast<size_t>(col.meta.rle.run_count) *
                            col.phys_type.ElementBytes();
            break;
          case TileEncoding::kForBp:
          case TileEncoding::kRowRef:
            break;
        }
        if (payload_bytes > 0U) {
          ExpectAlignedAndZeroTail(col.data, payload_bytes);
        }
      }
      if (col.phys_type.kind == PhysTypeKind::kSlice16) {
        const auto* slices = col.As<StringSlice>();
        for (uint32_t r = 0; r < col.phys_rows; ++r) {
          EXPECT_TRUE(slices[r].IsZeroPadded()) << "row=" << r;
        }
      }
    }
    if (col.null_bm != nullptr) {
      ExpectAlignedAndZeroTail(col.null_bm,
                               TileNullWords(col.phys_rows) * sizeof(uint64_t));
    }
  }
}

std::vector<uint8_t> PackBitsLe(const std::vector<uint64_t>& vals, uint8_t bw) {
  if (bw == 0 || vals.empty()) return {};
  std::vector<uint8_t> out((vals.size() * bw + 7U) / 8U, 0);
  for (size_t i = 0; i < vals.size(); ++i) {
    for (uint8_t b = 0; b < bw; ++b) {
      if (((vals[i] >> b) & 1ULL) != 0ULL) {
        const size_t pos = i * bw + b;
        out[pos >> 3U] |= static_cast<uint8_t>(1U << (pos & 7U));
      }
    }
  }
  return out;
}

std::vector<uint8_t> PackBitsMsb(const std::vector<uint64_t>& vals,
                                 uint8_t bw) {
  if (bw == 0 || vals.empty()) return {};
  std::vector<uint8_t> out((vals.size() * bw + 7U) / 8U, 0);
  for (size_t i = 0; i < vals.size(); ++i) {
    for (uint8_t b = 0; b < bw; ++b) {
      const auto src_bit = static_cast<uint8_t>(bw - 1U - b);
      if (((vals[i] >> src_bit) & 1ULL) != 0ULL) {
        const size_t pos = i * bw + b;
        out[pos >> 3U] |= static_cast<uint8_t>(1U << (7U - (pos & 7U)));
      }
    }
  }
  return out;
}

// Runs RunStageTierC0 and (when LLVM JIT is available) compares every output
// row, null bit, trailing null-word bit, logical_rows entry, and arena status
// against JitInt64Kernels::RunStage.
struct StageRunResult {
  uint64_t count{UINT64_MAX};
  uint64_t error_row{UINT64_MAX};
  std::vector<std::vector<int64_t>> values;
  std::vector<std::vector<uint64_t>> nulls;
  std::vector<uint32_t> logical_rows;
  std::unique_ptr<LambStageArena> arena;
};

struct FrameRaw {
  const LambScalar::Input* inputs{nullptr};
  const int64_t* literals{nullptr};
};

StageRunResult RunAndCompareJit(std::span<const LambScalar* const> projections,
                                const LambScalar* filter,
                                std::span<const FrameRaw> proj_frames,
                                FrameRaw filter_frame,
                                const uint32_t* selection, size_t count,
                                LambScalar::DecimalInputs decimals = {},
                                const StageProgram* stage = nullptr) {
  std::vector<VT> out_types;
  for (const LambScalar* p : projections) {
    if (p->outputs.empty()) {
      out_types.push_back(p->code.back().type);
    } else {
      for (const uint32_t r : p->outputs) out_types.push_back(p->code[r].type);
    }
  }
  const size_t nout = out_types.size();
  const size_t nw = std::max<size_t>(1U, NullWords(count));
  const size_t cap = std::max<size_t>(1U, count);

  StageRunResult c0;
  c0.arena = std::make_unique<LambStageArena>();
  c0.values.assign(nout, std::vector<int64_t>(cap, 0x5a5a5a5a));
  // Poison null words so any uncleared trailing bit fails the assertion.
  c0.nulls.assign(nout, std::vector<uint64_t>(nw, ~uint64_t{0}));
  if (filter != nullptr) c0.logical_rows.assign(cap, UINT32_MAX);
  std::vector<LambScalar::Output> c0_outs(nout);
  for (size_t k = 0; k < nout; ++k) {
    const FrameRaw fr = k < proj_frames.size() ? proj_frames[k] : FrameRaw{};
    c0_outs[k] = {fr.inputs, fr.literals, c0.values[k].data(),
                  c0.nulls[k].data()};
  }
  c0.count =
      RunStageTierC0(projections, filter, c0_outs, selection, 0, count,
                     filter_frame.inputs, filter_frame.literals,
                     filter != nullptr ? c0.logical_rows.data() : nullptr,
                     c0.arena.get(), decimals, stage, 0, &c0.error_row);

  if (c0.count != UINT64_MAX && (c0.count & 63U) != 0U) {
    const uint64_t trail_mask = ~((uint64_t{1} << (c0.count & 63U)) - 1ULL);
    for (size_t k = 0; k < nout; ++k) {
      EXPECT_EQ(c0.nulls[k][c0.count >> 6U] & trail_mask, 0ULL)
          << "uncleared trailing null bits col=" << k << " count=" << c0.count;
    }
  }

  if (JitInt64Kernels::Available()) {
    auto compiled =
        JitInt64Kernels::CompileStage(projections, filter, {}, decimals, stage);
    EXPECT_TRUE(compiled.has_value());
    if (compiled.has_value()) {
      LambStageArena jit_arena;
      std::vector<std::vector<int64_t>> jv(nout, std::vector<int64_t>(cap, 0));
      std::vector<std::vector<uint64_t>> jn(nout, std::vector<uint64_t>(nw, 0));
      std::vector<uint32_t> jrows(filter != nullptr ? cap : 0U, UINT32_MAX);
      std::vector<LambScalar::Output> j_outs(nout);
      for (size_t k = 0; k < nout; ++k) {
        const FrameRaw fr =
            k < proj_frames.size() ? proj_frames[k] : FrameRaw{};
        j_outs[k] = {fr.inputs, fr.literals, jv[k].data(), jn[k].data()};
      }
      const uint64_t jc = compiled->RunStage(
          j_outs, selection, count, filter_frame.inputs, filter_frame.literals,
          filter != nullptr ? jrows.data() : nullptr, &jit_arena);
      EXPECT_EQ(c0.count, jc) << "count=" << count;
      EXPECT_EQ(c0.arena->GetStatus().GetCode(),
                jit_arena.GetStatus().GetCode());
      if (c0.count == jc && c0.count != UINT64_MAX) {
        if (filter != nullptr) {
          for (uint64_t r = 0; r < c0.count; ++r) {
            EXPECT_EQ(c0.logical_rows[r], jrows[r]) << "r=" << r;
          }
        }
        for (size_t k = 0; k < nout; ++k) {
          const size_t used_words = NullWords(c0.count);
          for (size_t w = 0; w < used_words; ++w) {
            EXPECT_EQ(c0.nulls[k][w], jn[k][w]) << "col=" << k << " w=" << w;
          }
          for (uint64_t r = 0; r < c0.count; ++r) {
            if (GetBit(c0.nulls[k].data(), r)) continue;
            if (out_types[k] == VT::kDouble) {
              const double cd = std::bit_cast<double>(c0.values[k][r]);
              const double jd = std::bit_cast<double>(jv[k][r]);
              if (std::isnan(jd)) {
                EXPECT_TRUE(std::isnan(cd)) << "col=" << k << " r=" << r;
              } else {
                EXPECT_EQ(c0.values[k][r], jv[k][r])
                    << "col=" << k << " r=" << r << " c0=" << cd
                    << " jit=" << jd;
              }
            } else if (LambScalar::SliceInput(out_types[k])) {
              const auto* cs =
                  std::bit_cast<const StringSlice*>(c0.values[k][r]);
              const auto* js = std::bit_cast<const StringSlice*>(jv[k][r]);
              EXPECT_NE(cs, nullptr);
              EXPECT_NE(js, nullptr);
              if (cs != nullptr && js != nullptr) {
                EXPECT_EQ(cs->View(), js->View()) << "col=" << k << " r=" << r;
              }
            } else if (out_types[k] == VT::kNumeric) {
              const auto* cn =
                  std::bit_cast<const Numeric128*>(c0.values[k][r]);
              const auto* jn_val = std::bit_cast<const Numeric128*>(jv[k][r]);
              EXPECT_NE(cn, nullptr);
              EXPECT_NE(jn_val, nullptr);
              if (cn != nullptr && jn_val != nullptr) {
                EXPECT_EQ(cn->RawHi(), jn_val->RawHi()) << "r=" << r;
                EXPECT_EQ(cn->RawLo(), jn_val->RawLo()) << "r=" << r;
                EXPECT_EQ(cn->Scale(), jn_val->Scale()) << "r=" << r;
              }
            } else {
              EXPECT_EQ(c0.values[k][r], jv[k][r]) << "col=" << k << " r=" << r;
            }
          }
        }
      }
    }
  }
  return c0;
}

TEST(TierC0Test, Int64ArithmeticAndLengthsParity) {
  constexpr size_t kMax = 1025;
  std::vector<int64_t> a(kMax), b(kMax);
  std::vector<uint64_t> na(NullWords(kMax), 0), nb(NullWords(kMax), 0);
  std::vector<uint32_t> sel(kMax);
  for (size_t i = 0; i < kMax; ++i) {
    a[i] = static_cast<int64_t>(i) * 7 - 500;
    b[i] = static_cast<int64_t>((i % 11) + 1);
    if (i % 9 == 3) SetBit(na, i);
    if (i % 13 == 5) SetBit(nb, i);
    sel[i] = static_cast<uint32_t>((i * 37U + 5U) % kMax);
  }
  const int64_t lit = 19;
  const LambScalar prog{{{Kind::kInput, 0},
                         {Kind::kInput, 1},
                         {Kind::kFrameSlot, 0},
                         {Kind::kBinary, 0, 1, BO::kMultiply},
                         {Kind::kBinary, 3, 2, BO::kAdd},
                         {Kind::kBinary, 4, 1, BO::kSubtract}}};
  ASSERT_TRUE(prog.Valid());
  const LambScalar* projs[] = {&prog};
  const LambScalar::Input ins[] = {{a.data(), na.data()},
                                   {b.data(), nb.data()}};
  const FrameRaw pf[] = {{ins, &lit}};

  for (const size_t n : kLengths) {
    SCOPED_TRACE(n);
    const auto dense = RunAndCompareJit(projs, nullptr, pf, {}, nullptr, n);
    ASSERT_EQ(dense.count, n);
    for (size_t i = 0; i < n; ++i) {
      const bool expect_null = GetBit(na.data(), i) || GetBit(nb.data(), i);
      EXPECT_EQ(GetBit(dense.nulls[0].data(), i), expect_null);
      if (!expect_null) {
        EXPECT_EQ(dense.values[0][i], a[i] * b[i] + lit - b[i]);
      }
    }

    const auto picked = RunAndCompareJit(projs, nullptr, pf, {}, sel.data(), n);
    ASSERT_EQ(picked.count, n);
    for (size_t i = 0; i < n; ++i) {
      const uint32_t pr = sel[i];
      const bool expect_null = GetBit(na.data(), pr) || GetBit(nb.data(), pr);
      EXPECT_EQ(GetBit(picked.nulls[0].data(), i), expect_null);
      if (!expect_null) {
        EXPECT_EQ(picked.values[0][i], a[pr] * b[pr] + lit - b[pr]);
      }
    }
  }
}

TEST(TierC0Test, Int64OverflowDivModAndShifts) {
  const int64_t xs[] = {INT64_MIN, INT64_MAX, -1, 0, 1, -8, 42, INT64_MIN};
  const int64_t ys[] = {-1, 1, -1, 0, 63, 64, 1, 0};
  const uint64_t nx = 0ULL;
  const uint64_t ny = 0ULL;
  const LambScalar::Input ins[] = {{xs, &nx}, {ys, &ny}};
  const FrameRaw pf[] = {{ins, nullptr}};

  auto check_wrapped = [&](Inst op_inst, std::string_view label) {
    SCOPED_TRACE(label);
    const LambScalar prog{{{Kind::kInput, 0},
                           {Kind::kInput, 1},
                           op_inst,
                           {Kind::kNullIfError, 2}}};
    EXPECT_TRUE(prog.Valid());
    const LambScalar* projs[] = {&prog};
    return RunAndCompareJit(projs, nullptr, pf, {}, nullptr, 8);
  };

  const auto add = check_wrapped({Kind::kBinary, 0, 1, BO::kAdd}, "add");
  EXPECT_TRUE(GetBit(add.nulls[0].data(), 0));
  EXPECT_TRUE(GetBit(add.nulls[0].data(), 1));
  EXPECT_EQ(add.values[0][6], 43);

  const auto sub = check_wrapped({Kind::kBinary, 0, 1, BO::kSubtract}, "sub");
  EXPECT_FALSE(GetBit(sub.nulls[0].data(), 0));
  EXPECT_EQ(sub.values[0][0], INT64_MIN + 1);

  const auto mul = check_wrapped({Kind::kBinary, 0, 1, BO::kMultiply}, "mul");
  EXPECT_TRUE(GetBit(mul.nulls[0].data(), 0));

  const auto mod = check_wrapped({Kind::kBinary, 0, 1, BO::kModulo}, "mod");
  EXPECT_TRUE(GetBit(mod.nulls[0].data(), 0));
  EXPECT_TRUE(GetBit(mod.nulls[0].data(), 3));
  EXPECT_TRUE(GetBit(mod.nulls[0].data(), 7));
  EXPECT_EQ(mod.values[0][5], -8);

  const auto div = check_wrapped(
      {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kDiv, 2}, "div");
  EXPECT_TRUE(GetBit(div.nulls[0].data(), 0));
  EXPECT_TRUE(GetBit(div.nulls[0].data(), 3));
  EXPECT_EQ(div.values[0][2], 1);

  const auto shl = check_wrapped({Kind::kBinary, 0, 1, BO::kShiftLeft}, "shl");
  EXPECT_TRUE(GetBit(shl.nulls[0].data(), 0));
  EXPECT_EQ(shl.values[0][3], 0);
  EXPECT_EQ(shl.values[0][4], INT64_MIN);
  EXPECT_EQ(shl.values[0][5], 0);
  EXPECT_EQ(shl.values[0][6], 84);

  const auto shr = check_wrapped({Kind::kBinary, 0, 1, BO::kShiftRight}, "shr");
  EXPECT_TRUE(GetBit(shr.nulls[0].data(), 0));
  EXPECT_EQ(shr.values[0][5], 0);
  EXPECT_EQ(shr.values[0][6], 21);

  const int64_t neg_vals[] = {-1, -1, -1, -1, -1, -1};
  const int64_t sh_vals[] = {-1, 0, 1, 63, 64, -5};
  const uint64_t neg_null = uint64_t{1} << 5;
  const LambScalar::Input sh_ins[] = {{neg_vals, &neg_null},
                                      {sh_vals, nullptr}};
  const FrameRaw sh_pf[] = {{sh_ins, nullptr}};
  for (const bool builtin : {false, true}) {
    const Inst op =
        builtin ? Inst{Kind::kCallBuiltin,      0, 1, {}, VT::kInt64, {},
                       SF::kInternalShiftRight, 2}
                : Inst{Kind::kBinary, 0, 1, BO::kShiftRight};
    const LambScalar p{{{Kind::kInput, 0},
                        {Kind::kInput, 1},
                        op,
                        {Kind::kIsError, 2},
                        {Kind::kNullIfError, 2}},
                       {3, 4}};
    ASSERT_TRUE(p.Valid());
    const LambScalar* ps[] = {&p};
    const auto r = RunAndCompareJit(ps, nullptr, sh_pf, {}, nullptr, 6);
    ASSERT_EQ(r.count, 6U);
    EXPECT_EQ(r.values[0][0], 1);
    EXPECT_EQ(r.values[0][5], 0);
    EXPECT_EQ(r.values[1][1], -1);
    EXPECT_EQ(r.values[1][2], INT64_MAX);
    EXPECT_EQ(r.values[1][3], 1);
    EXPECT_EQ(r.values[1][4], 0);
    EXPECT_TRUE(GetBit(r.nulls[1].data(), 5));
  }

  const LambScalar unary_p{
      {{Kind::kInput, 0},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kMinus},
       {Kind::kNullIfError, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kAbs, 1},
       {Kind::kNullIfError, 3},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kSafeNegate, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kBitCount, 1},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kBitwiseNot},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kSign, 1}},
      {2, 4, 5, 6, 7, 8}};
  ASSERT_TRUE(unary_p.Valid());
  const LambScalar* ups[] = {&unary_p};
  const auto ur = RunAndCompareJit(ups, nullptr, pf, {}, nullptr, 8);
  ASSERT_EQ(ur.count, 8U);
  EXPECT_TRUE(GetBit(ur.nulls[0].data(), 0));
  EXPECT_TRUE(GetBit(ur.nulls[1].data(), 0));
  EXPECT_TRUE(GetBit(ur.nulls[2].data(), 0));
  EXPECT_EQ(ur.values[3][0], 1);
  EXPECT_EQ(ur.values[3][2], 64);
  EXPECT_EQ(ur.values[4][2], 0);
  EXPECT_EQ(ur.values[5][0], -1);
  EXPECT_EQ(ur.values[5][3], 0);
  EXPECT_EQ(ur.values[5][1], 1);
}

TEST(TierC0Test, DivMagicDerivedErrTags) {
  LambScalar prog;
  prog.code = {
      {Kind::kInput, 0, 0, {}, VT::kInt64},
      {Kind::kFrameSlot, 0, 0, {}, VT::kInt64},
      Inst::MakeDerived(DK::kDivMagicI64, 0, 0, VT::kInt64),
      {Kind::kBinary, 0, 1, BO::kModulo, VT::kInt64},
      {Kind::kImm, 0, 0, {}, VT::kInt64},
      {Kind::kIfError, 3, 4, {}, VT::kInt64},
  };
  prog.imm_words = {99};
  prog.SyncSlotCounts();
  ASSERT_TRUE(prog.Valid());
  const LambScalar* projs[] = {&prog};
  const int64_t xs[] = {17, 20, 25};
  const uint64_t nulls = 1ULL;
  const LambScalar::Input in{xs, &nulls};

  int64_t replay_lits[3] = {
      3, 0,
      static_cast<int64_t>(uint64_t{LambScalar::kDerivedErrReplay}
                           << LambScalar::kDivMagicErrShift)};
  const FrameRaw replay_pf[] = {{&in, replay_lits}};
  const auto rr = RunAndCompareJit(projs, nullptr, replay_pf, {}, nullptr, 3);
  EXPECT_EQ(rr.count, UINT64_MAX);
  EXPECT_EQ(rr.error_row, 1U);
  EXPECT_TRUE(rr.arena->GetStatus().ok());

  int64_t sql_lits[3] = {
      0, 0,
      static_cast<int64_t>(uint64_t{LambScalar::kDerivedErrSql}
                           << LambScalar::kDivMagicErrShift)};
  const FrameRaw sql_pf[] = {{&in, sql_lits}};
  const auto sr = RunAndCompareJit(projs, nullptr, sql_pf, {}, nullptr, 3);
  ASSERT_EQ(sr.count, 3U);
  EXPECT_TRUE(GetBit(sr.nulls[0].data(), 0));
  EXPECT_EQ(sr.values[0][1], 99);
  EXPECT_EQ(sr.values[0][2], 99);
}

TEST(TierC0Test, DoubleAndMixedSemanticsParity) {
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double neg_nan = std::bit_cast<double>(0xfff8000000000005ULL);
  const double inf = std::numeric_limits<double>::infinity();
  const double dmax = std::numeric_limits<double>::max();
  const double a[] = {0.0, -0.0, qnan, neg_nan, inf,    -inf, dmax,
                      1.5, -1.5, 2.5,  -0x1p63, 0x1p63, 4.0,  -4.0};
  const double b[] = {-0.0, 0.0, neg_nan, 1.0, 0.0, -0.0, dmax,
                      0.5,  0.0, qnan,    1.0, 1.0, 2.0,  -0.0};
  constexpr size_t kN = 14;
  const uint64_t na = 0ULL;
  const uint64_t nb = 0ULL;
  const LambScalar::Input ins[] = {{a, &na}, {b, &nb}};
  const FrameRaw pf[] = {{ins, nullptr}};

  Inst cast_bool{Kind::kCast, 0, 0, {}, VT::kInt64};
  cast_bool.predicate_result = true;
  const LambScalar prog{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kInput, 1, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, BO::kEquals, VT::kInt64},
       {Kind::kBinary, 0, 1, BO::kNotEquals, VT::kInt64},
       {Kind::kBinary, 0, 1, BO::kIsNotDistinctFrom, VT::kInt64},
       {Kind::kBinary, 0, 1, BO::kIsDistinctFrom, VT::kInt64},
       {Kind::kBinary, 0, 1, BO::kAdd, VT::kDouble},
       {Kind::kNullIfError, 6, 0, {}, VT::kDouble},
       {Kind::kBinary, 0, 1, BO::kDivide, VT::kDouble},
       {Kind::kNullIfError, 8, 0, {}, VT::kDouble},
       {Kind::kSafeCast, 0, 0, {}, VT::kInt64},
       cast_bool,
       {Kind::kNullIf, 0, 1, BO::kEquals, VT::kDouble},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kSqrt, 1},
       {Kind::kNullIfError, 13, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kDouble, {}, SF::kIeeeDivide, 2},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kSign, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kIsNan, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kIsInf, 1},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kDouble, {}, SF::kSafeDivide, 2},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kRound, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kFloor, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kCeil, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kTrunc, 1},
       {Kind::kUnary, 0, 0, {}, VT::kDouble, UO::kMinus}},
      {2,  3,  4,  5,  7,  9,  10, 11, 12, 14,
       15, 16, 17, 18, 19, 20, 21, 22, 23, 24}};
  ASSERT_TRUE(prog.Valid());
  const LambScalar* projs[] = {&prog};

  const auto r = RunAndCompareJit(projs, nullptr, pf, {}, nullptr, kN);

  ASSERT_EQ(r.count, kN);
  EXPECT_EQ(r.values[0][0], 1);
  EXPECT_EQ(r.values[0][2], 0);
  EXPECT_EQ(r.values[1][2], 1);
  EXPECT_EQ(r.values[1][3], 1);
  EXPECT_EQ(r.values[2][0], 1);
  EXPECT_EQ(r.values[2][2], 1);
  EXPECT_EQ(r.values[3][2], 0);
  EXPECT_TRUE(GetBit(r.nulls[4].data(), 6));
  EXPECT_TRUE(GetBit(r.nulls[5].data(), 0));
  EXPECT_TRUE(GetBit(r.nulls[5].data(), 4));
  EXPECT_TRUE(GetBit(r.nulls[5].data(), 5));
  EXPECT_EQ(r.values[6][7], 2);
  EXPECT_EQ(r.values[6][8], -2);
  EXPECT_EQ(r.values[6][9], 3);
  EXPECT_EQ(r.values[6][10], INT64_MIN);
  EXPECT_TRUE(GetBit(r.nulls[6].data(), 11));
  EXPECT_TRUE(GetBit(r.nulls[6].data(), 2));
  EXPECT_TRUE(GetBit(r.nulls[6].data(), 4));
  EXPECT_EQ(r.values[7][0], 0);
  EXPECT_EQ(r.values[7][1], 0);
  EXPECT_EQ(r.values[7][2], 1);
  EXPECT_EQ(r.values[7][4], 1);
  EXPECT_TRUE(GetBit(r.nulls[8].data(), 0));
  EXPECT_TRUE(GetBit(r.nulls[8].data(), 1));
  EXPECT_FALSE(GetBit(r.nulls[8].data(), 2));
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(r.values[8][2])));
  EXPECT_EQ(r.values[9][1], std::bit_cast<int64_t>(-0.0));
  EXPECT_TRUE(GetBit(r.nulls[9].data(), 13));
  EXPECT_EQ(r.values[11][1], std::bit_cast<int64_t>(0.0));

  const int64_t iv[] = {1, 2, 0};
  const double dv[] = {1.0, 2.5, -0.0};
  const LambScalar::Input mins[] = {{iv, nullptr}, {dv, nullptr}};
  const FrameRaw mpf[] = {{mins, nullptr}};
  const LambScalar mixed{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                          {Kind::kInput, 1, 0, {}, VT::kDouble},
                          {Kind::kBinary, 0, 1, BO::kAdd, VT::kDouble},
                          {Kind::kNullIf, 0, 1, BO::kEquals, VT::kInt64},
                          {Kind::kBinary, 0, 1, BO::kLessThan, VT::kInt64}},
                         {2, 3, 4}};
  ASSERT_TRUE(mixed.Valid());
  const LambScalar* mps[] = {&mixed};
  const auto mr = RunAndCompareJit(mps, nullptr, mpf, {}, nullptr, 3);
  ASSERT_EQ(mr.count, 3U);
  EXPECT_TRUE(GetBit(mr.nulls[1].data(), 0));
  EXPECT_EQ(mr.values[1][1], 2);
  EXPECT_TRUE(GetBit(mr.nulls[1].data(), 2));
  EXPECT_EQ(mr.values[2][1], 1);
}

TEST(TierC0Test, DateAndTimeParity) {
  const int64_t days[] = {-719162,      -719163,      0,        19723, -1,
                          kDateMinDays, kDateMaxDays, INT64_MAX};
  const int64_t deltas[] = {0, 1, 10, -30, 0, -1, 1, 0};
  const int64_t times_a[] = {0, 100, 500, 500, 999, 0, 1, 2};
  const int64_t times_b[] = {0, 200, 500, 100, 999, 1, 1, 0};
  const uint64_t nd = uint64_t{1} << 4;
  const LambScalar::Input ins[] = {{days, &nd}, {deltas, nullptr}};
  const FrameRaw pf[] = {{ins, nullptr}};

  const LambScalar parts{
      {{Kind::kInput, 0, 0, {}, VT::kDate},
       {Kind::kInput, 1, 0, {}, VT::kInt64},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractYear, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractMonth, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractDay, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractQuarter, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractDayofweek, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractWeekday, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractDayofyear, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractWeek, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractIsoweek, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractIsoyear, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kExtractHour, 1},
       {Kind::kCallBuiltin,
        0,
        0,
        {},
        VT::kInt64,
        {},
        SF::kExtractNanosecond,
        1},
       {Kind::kBinary, 0, 1, BO::kAdd, VT::kDate},
       {Kind::kNullIfError, 14, 0, {}, VT::kDate}},
      {2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 15}};
  ASSERT_TRUE(parts.Valid());
  const LambScalar* pps[] = {&parts};
  const auto pr = RunAndCompareJit(pps, nullptr, pf, {}, nullptr, 8);
  ASSERT_EQ(pr.count, 8U);
  EXPECT_EQ(pr.values[0][0], 1);
  EXPECT_EQ(pr.values[1][0], 1);
  EXPECT_EQ(pr.values[2][0], 1);
  EXPECT_EQ(pr.values[0][2], 1970);
  EXPECT_EQ(pr.values[10][2], 0);
  EXPECT_EQ(pr.values[11][2], 0);
  EXPECT_TRUE(GetBit(pr.nulls[12].data(), 5));
  EXPECT_TRUE(GetBit(pr.nulls[12].data(), 6));
  EXPECT_EQ(pr.values[12][7], kDateMaxDays);

  const LambScalar::Input cast_in[] = {{days, nullptr}};
  const FrameRaw cast_pf[] = {{cast_in, nullptr}};
  const LambScalar cast_date{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                              {Kind::kSafeCast, 0, 0, {}, VT::kDate}}};
  ASSERT_TRUE(cast_date.Valid());
  const LambScalar* cps[] = {&cast_date};
  const auto cr = RunAndCompareJit(cps, nullptr, cast_pf, {}, nullptr, 8);
  ASSERT_EQ(cr.count, 8U);
  EXPECT_FALSE(GetBit(cr.nulls[0].data(), 0));
  EXPECT_EQ(cr.values[0][0], -719162);
  EXPECT_TRUE(GetBit(cr.nulls[0].data(), 1));
  EXPECT_FALSE(GetBit(cr.nulls[0].data(), 6));
  EXPECT_TRUE(GetBit(cr.nulls[0].data(), 7));

  const StringSlice units[] = {MakeSlice("month"), MakeSlice("")};
  const uint64_t unit_null = 2ULL;
  const int64_t d2[] = {19740, 19740};
  const LambScalar::Input dt_ins[] = {{d2, nullptr}, {units, &unit_null}};
  const FrameRaw dt_pf[] = {{dt_ins, nullptr}};
  const LambScalar dt_prog{
      {{Kind::kInput, 0, 0, {}, VT::kDate},
       {Kind::kInput, 1, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kDate, {}, SF::kDateTrunc, 2}}};
  ASSERT_TRUE(dt_prog.Valid());
  const LambScalar* dtps[] = {&dt_prog};
  const auto dtr = RunAndCompareJit(dtps, nullptr, dt_pf, {}, nullptr, 2);
  ASSERT_EQ(dtr.count, 2U);
  EXPECT_FALSE(GetBit(dtr.nulls[0].data(), 1));
  EXPECT_EQ(dtr.values[0][1], 19740);

  const LambScalar::Input tins[] = {{times_a, &nd}, {times_b, nullptr}};
  const FrameRaw tpf[] = {{tins, nullptr}};
  const LambScalar tprog{
      {{Kind::kInput, 0, 0, {}, VT::kTime},
       {Kind::kInput, 1, 0, {}, VT::kTime},
       {Kind::kBinary, 0, 1, BO::kLessThan, VT::kInt64},
       {Kind::kBinary, 0, 1, BO::kIsDistinctFrom, VT::kInt64},
       {Kind::kNullIf, 0, 1, BO::kEquals, VT::kTime}},
      {2, 3, 4}};
  ASSERT_TRUE(tprog.Valid());
  const LambScalar* tps[] = {&tprog};
  const auto tr = RunAndCompareJit(tps, nullptr, tpf, {}, nullptr, 8);
  ASSERT_EQ(tr.count, 8U);
  EXPECT_EQ(tr.values[0][1], 1);
  EXPECT_EQ(tr.values[1][4], 1);
  EXPECT_TRUE(GetBit(tr.nulls[2].data(), 2));
}

TEST(TierC0Test, ThreeValuedLogicAndShortCircuitParity) {
  const int64_t lv[] = {0, 0, 0, 1, 1, 1, 0, 0, 0, 0, 1, 2};
  const int64_t rv[] = {0, 1, 0, 0, 1, 0, 0, 1, 0, 2, 2, 0};
  const uint64_t ln = (1ULL << 6) | (1ULL << 7) | (1ULL << 8);
  const uint64_t rn = (1ULL << 2) | (1ULL << 5) | (1ULL << 8);
  const LambScalar::Input ins[] = {{lv, &ln}, {rv, &rn}};
  const FrameRaw pf[] = {{ins, nullptr}};

  Inst and_nie{Kind::kNullIfError, 5, 0, {}, VT::kInt64};
  and_nie.predicate_result = true;
  Inst or_nie{Kind::kNullIfError, 9, 0, {}, VT::kInt64};
  or_nie.predicate_result = true;
  Inst xor_nie{Kind::kNullIfError, 11, 0, {}, VT::kInt64};
  xor_nie.predicate_result = true;
  const LambScalar prog{{{Kind::kInput, 0},
                         {Kind::kInput, 1},
                         {Kind::kCheckBool, 0, 0, BO::kAnd},
                         Inst::MakeMask(MaskOp::kAndRight, 2),
                         {Kind::kCheckBool, 1, 0, BO::kAnd},
                         {Kind::kBinary, 2, 4, BO::kAnd},
                         {Kind::kIsError, 5},
                         Inst::MakeMask(MaskOp::kOrRight, 2),
                         {Kind::kCheckBool, 1, 0, BO::kOr},
                         {Kind::kBinary, 2, 8, BO::kOr},
                         {Kind::kIsError, 9},
                         {Kind::kBinary, 0, 1, BO::kXor},
                         {Kind::kIsError, 11},
                         and_nie,
                         or_nie,
                         xor_nie},
                        {6, 13, 10, 14, 12, 15},
                        {0, 0, 0, 0, 4, 0, 0, 0, 8, 0, 0, 0, 0, 0, 0, 0}};
  ASSERT_TRUE(prog.Valid());
  const LambScalar* projs[] = {&prog};

  const auto r = RunAndCompareJit(projs, nullptr, pf, {}, nullptr, 12);

  ASSERT_EQ(r.count, 12U);
  EXPECT_EQ(r.values[0][9], 0);
  EXPECT_EQ(r.values[1][9], 0);
  EXPECT_EQ(r.values[0][10], 1);
  EXPECT_EQ(r.values[0][11], 1);
  EXPECT_EQ(r.values[2][10], 0);
  EXPECT_EQ(r.values[3][10], 1);
  EXPECT_EQ(r.values[2][9], 1);
  EXPECT_EQ(r.values[4][9], 1);
  EXPECT_EQ(r.values[4][10], 1);
  EXPECT_EQ(r.values[1][6], 0);
  EXPECT_TRUE(GetBit(r.nulls[1].data(), 7));
  EXPECT_EQ(r.values[3][7], 1);
  EXPECT_TRUE(GetBit(r.nulls[3].data(), 6));
  EXPECT_EQ(r.values[5][1], 1);
  EXPECT_EQ(r.values[5][4], 0);

  // Short-circuit AND with throwing RHS (10 / 0) when LHS is FALSE vs NULL.
  const int64_t cond[] = {0, 1, 0};
  const uint64_t cn = 1ULL << 2;
  const int64_t den[] = {0, 2, 0};
  const LambScalar::Input sc_ins[] = {{cond, &cn}, {den, nullptr}};
  const FrameRaw sc_pf[] = {{sc_ins, nullptr}};
  const LambScalar sc_prog{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kCheckBool, 0, 0, BO::kAnd},
       Inst::MakeMask(MaskOp::kAndRight, 2),
       {Kind::kImm, 0},
       {Kind::kCallBuiltin, 4, 1, {}, VT::kInt64, {}, SF::kDiv, 2},
       {Kind::kBinary, 5, 4, BO::kLessThan},
       {Kind::kBinary, 2, 6, BO::kAnd},
       {Kind::kIsError, 7}},
      {},
      {0, 0, 0, 0, 4, 4, 4, 0, 0},
      {},
      {10}};
  ASSERT_TRUE(sc_prog.Valid());
  const LambScalar* sc_ps[] = {&sc_prog};
  const auto scr = RunAndCompareJit(sc_ps, nullptr, sc_pf, {}, nullptr, 3);
  ASSERT_EQ(scr.count, 3U);
  EXPECT_EQ(scr.values[0][0], 0);
  EXPECT_EQ(scr.values[0][1], 0);
  EXPECT_EQ(scr.values[0][2], 1);
}

TEST(TierC0Test, ControlFlowAndCastsParity) {
  const int64_t c[] = {1, 0, 0, 1};
  const uint64_t cn = 1ULL << 2;
  const int64_t x[] = {10, 0, 5, 0};
  const uint64_t xn = 1ULL << 1;
  const double d[] = {1.5, 2.5, 3.5, 4.5};
  const LambScalar::Input ins[] = {{c, &cn}, {x, &xn}, {d, nullptr}};
  const FrameRaw pf[] = {{ins, nullptr}};

  const LambScalar clean_prog{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kInput, 2, 0, {}, VT::kDouble},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kIsTrue},
       Inst::MakeMask(MaskOp::kIsTrue, 3),
       Inst::MakeMask(MaskOp::kIsNotTrue, 3),
       {Kind::kImm, 0},
       {Kind::kCallBuiltin, 6, 1, {}, VT::kInt64, {}, SF::kDiv, 2},
       {Kind::kBinary, 2, 2, BO::kAdd, VT::kDouble},
       {Kind::kSelect, 3, 0, {}, VT::kDouble},
       Inst::MakeMask(MaskOp::kOnError, 9),
       {Kind::kImm, 1, 0, {}, VT::kDouble},
       {Kind::kIfError, 9, 11, {}, VT::kDouble},
       Inst::MakeMask(MaskOp::kIsNull, 1),
       {Kind::kImm, 2},
       {Kind::kCoalesce, 1, 14, {}, VT::kInt64},
       {Kind::kSafeCast, 9, 0, {}, VT::kInt64},
       {Kind::kIsError, 16},
       Inst::MakeMask(MaskOp::kOnOk, 9),
       {Kind::kUnary, 9, 0, {}, VT::kDouble, UO::kMinus},
       {Kind::kBinary, 9, 19, BO::kAdd, VT::kDouble},
       {Kind::kNullIfError, 20, 0, {}, VT::kDouble},
       {Kind::kNull, 0, 0, {}, VT::kInt64}},
      {12, 15, 17, 21, 22},
      {0, 0, 0, 0, 0, 0, 0, 5, 6, 0, 0, 11, 0, 0, 14, 0, 0, 0, 0, 19, 0, 0, 0},
      {7, 8},
      {100, std::bit_cast<int64_t>(-99.0), 777}};
  ASSERT_TRUE(clean_prog.Valid());
  const LambScalar* projs[] = {&clean_prog};

  const auto r = RunAndCompareJit(projs, nullptr, pf, {}, nullptr, 4);

  ASSERT_EQ(r.count, 4U);
  EXPECT_EQ(std::bit_cast<double>(r.values[0][0]), 10.0);
  EXPECT_EQ(std::bit_cast<double>(r.values[0][1]), 5.0);
  EXPECT_EQ(std::bit_cast<double>(r.values[0][2]), 7.0);
  EXPECT_EQ(std::bit_cast<double>(r.values[0][3]), -99.0);
  EXPECT_EQ(r.values[1][0], 10);
  EXPECT_EQ(r.values[1][1], 777);
  // SAFE_CAST must NOT swallow a child SQL error (row 3: 100 / 0).
  EXPECT_EQ(r.values[2][0], 0);
  EXPECT_EQ(r.values[2][3], 1);
  EXPECT_EQ(std::bit_cast<double>(r.values[3][0]), 0.0);
  EXPECT_TRUE(GetBit(r.nulls[3].data(), 3));
  EXPECT_TRUE(GetBit(r.nulls[4].data(), 0));
}

TEST(TierC0Test, StringsBytesLikeInSetAndEmptyInParity) {
  const std::string long_a = "alpha_long_string_value_01";
  const std::string long_b = "beta_long_string_value_02";
  const std::string utf8 = "a\xC3\xA9z";
  const std::string hi_byte = "\x80x";
  const StringSlice sv[] = {MakeSlice("abc"),  MakeSlice(long_a),
                            MakeSlice(long_b), MakeSlice(""),
                            MakeSlice(utf8),   MakeSlice(hi_byte),
                            MakeSlice("42"),   MakeSlice("nope")};
  const uint64_t sn = 1ULL << 2;
  const LambScalar::Input sin{sv, &sn};
  auto lit_frame = MakeTextFrame("alpha_long_string_value_01");
  const FrameRaw spf[] = {{&sin, lit_frame.data()}};

  const LambScalar str_prog{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kFrameSlot, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kLength, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kByteLength, 1},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kAscii, 1},
       {Kind::kNullIfError, 4, 0, {}, VT::kInt64},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kUpper, 1},
       {Kind::kCoalesce, 0, 1, {}, VT::kVarChar},
       {Kind::kNullIf, 0, 1, BO::kEquals, VT::kVarChar},
       {Kind::kSafeCast, 0, 0, {}, VT::kInt64},
       {Kind::kBinary, 0, 1, BO::kIsDistinctFrom, VT::kInt64},
       {Kind::kEmptyIn, 0, 0, {}, VT::kInt64}},
      {2, 3, 5, 6, 7, 8, 9, 10, 11}};
  ASSERT_TRUE(str_prog.Valid());
  const LambScalar* sps[] = {&str_prog};
  const auto sr = RunAndCompareJit(sps, nullptr, spf, {}, nullptr, 8);
  ASSERT_EQ(sr.count, 8U);
  EXPECT_EQ(sr.values[0][4], 3);
  EXPECT_EQ(sr.values[1][4], 4);
  EXPECT_EQ(sr.values[2][3], 0);
  EXPECT_TRUE(GetBit(sr.nulls[2].data(), 5));
  EXPECT_EQ(std::bit_cast<const StringSlice*>(sr.values[4][2])->View(), long_a);
  EXPECT_TRUE(GetBit(sr.nulls[5].data(), 1));
  EXPECT_EQ(sr.values[6][6], 42);
  EXPECT_TRUE(GetBit(sr.nulls[6].data(), 7));
  EXPECT_EQ(sr.values[8][2], 0);
  EXPECT_FALSE(GetBit(sr.nulls[8].data(), 2));

  // BYTES ASCII accepts >= 128 without error.
  const LambScalar bytes_prog{
      {{Kind::kInput, 0, 0, {}, VT::kBytes},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kAscii, 1}}};
  ASSERT_TRUE(bytes_prog.Valid());
  const LambScalar* bps[] = {&bytes_prog};
  const FrameRaw bpf[] = {{&sin, nullptr}};
  const auto br = RunAndCompareJit(bps, nullptr, bpf, {}, nullptr, 6);
  ASSERT_EQ(br.count, 6U);
  EXPECT_EQ(br.values[0][5], 0x80);

  // LIKE with valid prefix, kDerivedErrSql (catchable), kDerivedErrReplay.
  const LambScalar like_prog{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kFrameSlot, 0, 0, {}, VT::kVarChar},
       Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
       {Kind::kBinary, 0, 1, BO::kLike},
       {Kind::kIsError, 3}}};
  ASSERT_TRUE(like_prog.Valid());
  const LambScalar* lps[] = {&like_prog};
  auto pfx_frame = MakeTextFrame("ab%", 1);
  ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, pfx_frame));
  const LambScalar like_val{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kFrameSlot, 0, 0, {}, VT::kVarChar},
       Inst::MakeDerived(DK::kLikeDesc, 0, 0, VT::kVarChar),
       {Kind::kBinary, 0, 1, BO::kLike}}};
  const LambScalar* lvps[] = {&like_val};
  const FrameRaw lpf[] = {{&sin, pfx_frame.data()}};
  const auto lr = RunAndCompareJit(lvps, nullptr, lpf, {}, nullptr, 4);
  ASSERT_EQ(lr.count, 4U);
  EXPECT_EQ(lr.values[0][0], 1);
  EXPECT_EQ(lr.values[0][1], 0);
  EXPECT_TRUE(GetBit(lr.nulls[0].data(), 2));

  auto bad_like = MakeTextFrame("abc\\", 1);
  ASSERT_TRUE(PopulateLambDerivedFrame(like_prog, bad_like));
  const FrameRaw blpf[] = {{&sin, bad_like.data()}};
  const auto blr = RunAndCompareJit(lps, nullptr, blpf, {}, nullptr, 4);
  ASSERT_EQ(blr.count, 4U);
  EXPECT_EQ(blr.values[0][0], 1);
  EXPECT_EQ(blr.values[0][2], 0);

  auto replay_like = MakeTextFrame("ab%", 1);
  replay_like[1] = std::bit_cast<int64_t>(UINT64_MAX);
  replay_like[2] = LambScalar::kDerivedErrReplay;
  const FrameRaw rlpf[] = {{&sin, replay_like.data()}};
  const auto rlr = RunAndCompareJit(lps, nullptr, rlpf, {}, nullptr, 4);
  EXPECT_EQ(rlr.count, UINT64_MAX);
  EXPECT_EQ(rlr.error_row, 0U);

  // kInSet (INT64 with NULL in set, STRING, and deferred kDerivedErrReplay).
  auto in_int = std::make_shared<InExpression>(
      ColumnValueExp("x"),
      std::vector<Expression>{ConstantValueExp(Value(int64_t{10})),
                              ConstantValueExp(Value(int64_t{20})),
                              ConstantValueExp(Value(int64_t{30})),
                              ConstantValueExp(Value(int64_t{40})),
                              ConstantValueExp(Value())});
  const LambScalar in_prog{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                            Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kInt64),
                            {Kind::kInSet, 0, 0}}};
  ASSERT_TRUE(in_prog.Valid());
  std::array<int64_t, 3> in_frame{std::bit_cast<int64_t>(in_int.get()), 0, 0};
  ASSERT_TRUE(PopulateLambDerivedFrame(in_prog, in_frame));
  const int64_t ix[] = {10, 15, 40, 99};
  const uint64_t ixn = 1ULL << 3;
  const LambScalar::Input iin{ix, &ixn};
  const FrameRaw ipf[] = {{&iin, in_frame.data()}};
  const LambScalar* ips[] = {&in_prog};
  const auto ir = RunAndCompareJit(ips, nullptr, ipf, {}, nullptr, 4);
  if (!InExpression::FastInDisabled()) {
    ASSERT_EQ(in_frame[2], LambScalar::kDerivedErrOk);
  }
  if (in_frame[2] == LambScalar::kDerivedErrOk) {
    ASSERT_EQ(ir.count, 4U);
    EXPECT_EQ(ir.values[0][0], 1);
    EXPECT_TRUE(GetBit(ir.nulls[0].data(), 1));
    EXPECT_EQ(ir.values[0][2], 1);
    EXPECT_TRUE(GetBit(ir.nulls[0].data(), 3));
  }

  auto in_str = std::make_shared<InExpression>(
      ColumnValueExp("s"),
      std::vector<Expression>{ConstantValueExp(Value(std::string("abc"))),
                              ConstantValueExp(Value(std::string(long_a))),
                              ConstantValueExp(Value(std::string("z1"))),
                              ConstantValueExp(Value(std::string("z2"))),
                              ConstantValueExp(Value(std::string("z3")))});
  const LambScalar in_sprog{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kVarChar),
       {Kind::kInSet, 0, 0}}};
  std::array<int64_t, 3> ins_frame{std::bit_cast<int64_t>(in_str.get()), 0, 0};
  ASSERT_TRUE(PopulateLambDerivedFrame(in_sprog, ins_frame));
  const FrameRaw ispf[] = {{&sin, ins_frame.data()}};
  const LambScalar* isps[] = {&in_sprog};
  const auto isr = RunAndCompareJit(isps, nullptr, ispf, {}, nullptr, 4);
  if (!InExpression::FastInDisabled()) {
    ASSERT_EQ(ins_frame[2], LambScalar::kDerivedErrOk);
  }
  if (ins_frame[2] == LambScalar::kDerivedErrOk) {
    ASSERT_EQ(isr.count, 4U);
    EXPECT_EQ(isr.values[0][0], 1);
    EXPECT_EQ(isr.values[0][1], 1);
    EXPECT_TRUE(GetBit(isr.nulls[0].data(), 2));
    EXPECT_EQ(isr.values[0][3], 0);
  }

  // Null set / kDerivedErrReplay is ignored on NULL lanes, fatal (uncaught by
  // ISERROR) on active non-NULL lanes.
  const LambScalar in_iserr{
      {{Kind::kInput, 0, 0, {}, VT::kInt64},
       Inst::MakeDerived(DK::kInSetDesc, 0, 0, VT::kInt64),
       {Kind::kInSet, 0, 0},
       {Kind::kIsError, 2}}};
  std::array<int64_t, 3> bad_in{0, 0, LambScalar::kDerivedErrReplay};
  const uint64_t all_null = 0x3ULL;
  const LambScalar::Input null_iin{ix, &all_null};
  const FrameRaw n_ipf[] = {{&null_iin, bad_in.data()}};
  const LambScalar* ieps[] = {&in_iserr};
  const auto nir = RunAndCompareJit(ieps, nullptr, n_ipf, {}, nullptr, 2);
  ASSERT_EQ(nir.count, 2U);
  EXPECT_EQ(nir.values[0][0], 0);

  const uint64_t first_null = 1ULL;
  const LambScalar::Input one_iin{ix, &first_null};
  const FrameRaw o_ipf[] = {{&one_iin, bad_in.data()}};
  const auto oir = RunAndCompareJit(ieps, nullptr, o_ipf, {}, nullptr, 2);
  EXPECT_EQ(oir.count, UINT64_MAX);
  EXPECT_EQ(oir.error_row, 1U);
  EXPECT_TRUE(oir.arena->GetStatus().ok());
}

TEST(TierC0Test, NumericDec64Dec128BoxedAndCorruptScale) {
  const int64_t d64[] = {100, 250, -50, 0};
  const Decimal128Bits d128[] = {
      Decimal128Bits::FromInt64(10), Decimal128Bits::FromInt64(100),
      Decimal128Bits::FromInt64(50), Decimal128Bits::FromInt64(0)};
  const Value boxed[] = {Value::Numeric(Numeric128::FromInt64(1, 2)),
                         Value::Numeric(Numeric128::FromRaw(0, 250, 2)),
                         Value::Numeric(Numeric128::FromRaw(-1, ~49ULL, 2)),
                         Value()};
  const uint64_t n_last = 1ULL << 3;
  const auto lit = MakeNumericFrame(0, 10, 1);  // 1.0
  const LambScalar prog{
      {{Kind::kInput, 0, 0, {}, VT::kNumeric},
       {Kind::kInput, 1, 0, {}, VT::kNumeric},
       {Kind::kFrameSlot, 0, 0, {}, VT::kNumeric},
       {Kind::kBinary, 0, 1, BO::kAdd, VT::kNumeric},
       {Kind::kNullIf, 0, 2, BO::kEquals, VT::kNumeric},
       {Kind::kBinary, 0, 1, BO::kIsNotDistinctFrom, VT::kInt64},
       {Kind::kUnary, 0, 0, {}, VT::kNumeric, UO::kMinus}},
      {3, 4, 5, 6}};
  ASSERT_TRUE(prog.Valid());
  const LambScalar* projs[] = {&prog};

  const LambScalar::Input packed_ins[] = {{d64, &n_last}, {d128, &n_last}};
  const LambScalar::DecimalInput dec_specs[] = {{DecimalLayout::kDec64, 2},
                                                {DecimalLayout::kDec128, 1}};
  const std::span<const LambScalar::DecimalInput> dec_frames[] = {dec_specs};
  const FrameRaw ppf[] = {{packed_ins, lit.data()}};
  const auto pr =
      RunAndCompareJit(projs, nullptr, ppf, {}, nullptr, 4, dec_frames);
  ASSERT_EQ(pr.count, 4U);
  EXPECT_TRUE(GetBit(pr.nulls[1].data(), 0));
  EXPECT_FALSE(GetBit(pr.nulls[1].data(), 1));
  EXPECT_EQ(std::bit_cast<const Numeric128*>(pr.values[1][1])->Scale(), 2U);
  EXPECT_EQ(pr.values[2][0], 1);
  EXPECT_EQ(pr.values[2][3], 1);

  const LambScalar::Input boxed_ins[] = {{boxed, &n_last}, {boxed, &n_last}};
  const FrameRaw bpf[] = {{boxed_ins, lit.data()}};
  const auto br = RunAndCompareJit(projs, nullptr, bpf, {}, nullptr, 4);
  ASSERT_EQ(br.count, 4U);

  // All-NULL numeric input with values == nullptr.
  const uint64_t all_null = 0x3ULL;
  const LambScalar::Input null_ins[] = {{nullptr, &all_null},
                                        {nullptr, &all_null}};
  const FrameRaw npf[] = {{null_ins, lit.data()}};
  const auto nr = RunAndCompareJit(projs, nullptr, npf, {}, nullptr, 2);
  ASSERT_EQ(nr.count, 2U);
  EXPECT_TRUE(GetBit(nr.nulls[0].data(), 0));
  EXPECT_EQ(nr.values[2][0], 1);

  // Invalid kFrameSlot scale (> kMaxScale) -> fatal kCorrupt, uncaught by
  // IFERROR.
  const auto bad_lit = MakeNumericFrame(0, 1, Numeric128::kMaxScale + 1);
  const LambScalar bad_prog{{{Kind::kFrameSlot, 0, 0, {}, VT::kNumeric},
                             {Kind::kIsError, 0, 0, {}, VT::kInt64}}};
  ASSERT_TRUE(bad_prog.Valid());
  const LambScalar* bad_ps[] = {&bad_prog};
  const FrameRaw bad_pf[] = {{nullptr, bad_lit.data()}};
  const auto bad_r = RunAndCompareJit(bad_ps, nullptr, bad_pf, {}, nullptr, 1);
  EXPECT_EQ(bad_r.count, UINT64_MAX);
  EXPECT_EQ(bad_r.arena->GetStatus().GetCode(), StatusCode::kCorrupt);

  // kPromoteNumeric keeps scale 0.
  const int64_t iv[] = {7, -3};
  const LambScalar::Input iin{iv, nullptr};
  const FrameRaw ipf[] = {{&iin, nullptr}};
  const LambScalar prom{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                         {Kind::kPromoteNumeric, 0, 0, {}, VT::kNumeric}}};
  ASSERT_TRUE(prom.Valid());
  const LambScalar* pmps[] = {&prom};
  const auto pmr = RunAndCompareJit(pmps, nullptr, ipf, {}, nullptr, 2);
  ASSERT_EQ(pmr.count, 2U);
  EXPECT_EQ(std::bit_cast<const Numeric128*>(pmr.values[0][0])->Scale(), 0U);
}

TEST(TierC0Test, SingleExplicitRootMultiRootFusedAndUnalignedTail) {
  constexpr size_t kN = 140;
  std::vector<int64_t> x(kN);
  std::vector<uint64_t> nx(NullWords(kN), 0);
  for (size_t i = 0; i < kN; ++i) {
    x[i] = static_cast<int64_t>(i);
    if (i % 7 == 0) SetBit(nx, i);
  }
  const LambScalar::Input in{x.data(), nx.data()};

  // Explicit outputs.size() == 1.
  const LambScalar single_explicit{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, BO::kAdd}},
      {2},
      {},
      {},
      {5}};
  ASSERT_TRUE(single_explicit.Valid());
  const LambScalar* se_ps[] = {&single_explicit};
  const FrameRaw se_pf[] = {{&in, nullptr}};
  const auto ser = RunAndCompareJit(se_ps, nullptr, se_pf, {}, nullptr, 70);
  ASSERT_EQ(ser.count, 70U);
  EXPECT_EQ(ser.values[0][1], 6);

  // Unfiltered tail: start_row = 64, count = 70, initial_out_count = 64.
  std::vector<int64_t> out_v(70, -1);
  std::vector<uint64_t> out_n(2, ~uint64_t{0});
  out_n[0] = 0x123456789abcdef0ULL;
  const LambScalar::Output out_desc[] = {
      {&in, nullptr, out_v.data(), out_n.data()}};
  const uint64_t tail_cnt =
      RunStageTierC0(se_ps, nullptr, out_desc, nullptr, 64, 70, nullptr,
                     nullptr, nullptr, nullptr, {}, nullptr, 64);
  ASSERT_EQ(tail_cnt, 70U);
  EXPECT_EQ(out_n[0], 0x123456789abcdef0ULL);
  EXPECT_EQ(out_n[1], ser.nulls[0][1]);
  for (size_t i = 64; i < 70; ++i) {
    if (!GetBit(nx.data(), i)) EXPECT_EQ(out_v[i], static_cast<int64_t>(i) + 5);
  }

  // Fused filter + reordered multi-root projection (outputs[1] has null
  // inputs/literals; only outputs[0] supplies the frame).
  const LambScalar filter{{{Kind::kInput, 0},
                           {Kind::kImm, 0},
                           {Kind::kBinary, 0, 1, BO::kModulo},
                           {Kind::kImm, 1},
                           {Kind::kBinary, 2, 3, BO::kEquals}},
                          {},
                          {},
                          {},
                          {2, 1}};
  const LambScalar multi{{{Kind::kInput, 0},
                          {Kind::kImm, 0},
                          {Kind::kBinary, 0, 1, BO::kMultiply},
                          {Kind::kNullIf, 0, 1, BO::kEquals}},
                         {3, 2},
                         {},
                         {},
                         {65}};
  ASSERT_TRUE(filter.Valid() && multi.Valid());
  const LambScalar* mps[] = {&multi};
  const FrameRaw mpf[] = {{&in, nullptr}};
  const auto full =
      RunAndCompareJit(mps, &filter, mpf, {&in, nullptr}, nullptr, 70);
  ASSERT_NE(full.count, UINT64_MAX);

  // Filtered unaligned initial_out_count = 13 with start_row = 64, count = 70.
  std::vector<int64_t> fv0(70, -1), fv1(70, -1);
  std::vector<uint64_t> fn0(2, ~uint64_t{0}), fn1(2, ~uint64_t{0});
  const uint64_t low13 = 0x1555ULL;
  fn0[0] = (~uint64_t{0} << 13U) | low13;
  fn1[0] = (~uint64_t{0} << 13U) | 0x0aaaULL;
  std::vector<uint32_t> lrows(70, 9999U);
  const LambScalar::Output fouts[] = {
      {&in, nullptr, fv0.data(), fn0.data()},
      {nullptr, nullptr, fv1.data(), fn1.data()}};
  const uint64_t fcnt =
      RunStageTierC0(mps, &filter, fouts, nullptr, 64, 70, &in, nullptr,
                     lrows.data(), nullptr, {}, nullptr, 13);
  // Odd non-null rows in [64, 70): 65, 67, 69 (3 rows -> 16 total).
  ASSERT_EQ(fcnt, 16U);
  EXPECT_EQ(lrows[12], 9999U);
  EXPECT_EQ(lrows[13], 65U);
  EXPECT_EQ(lrows[14], 67U);
  EXPECT_EQ(lrows[15], 69U);
  // Row 65 is NULLIF(65, 65) => NULL at bit 13; 67, 69 non-NULL; bits >= 16 ==
  // 0.
  EXPECT_EQ(fn0[0], low13 | (1ULL << 13U));
  EXPECT_EQ(fn1[0], 0x0aaaULL);
  EXPECT_EQ(fv0[14], 67);
  EXPECT_EQ(fv1[13], 65 * 65);

  // Crossing a 64-bit word boundary from unaligned initial_out_count = 60.
  std::vector<int64_t> cv(kN, -1);
  std::vector<uint64_t> cn(3, ~uint64_t{0});
  const uint64_t low60 = 0x0fedcba987654321ULL;
  cn[0] = (0xFULL << 60U) | low60;
  std::vector<uint32_t> crows(kN, 0);
  const LambScalar::Output couts[] = {{&in, nullptr, cv.data(), cn.data()}};
  const LambScalar pass_all{
      {{Kind::kImm, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, BO::kEquals}},
      {},
      {},
      {},
      {1}};
  const uint64_t ccnt =
      RunStageTierC0(se_ps, &pass_all, couts, nullptr, 64, 134, nullptr,
                     nullptr, crows.data(), nullptr, {}, nullptr, 60);
  ASSERT_EQ(ccnt, 130U);
  EXPECT_EQ(cn[0] & ((1ULL << 60U) - 1ULL), low60);
  for (size_t i = 0; i < 70; ++i) {
    EXPECT_EQ(GetBit(cn.data(), 60 + i), GetBit(nx.data(), 64 + i)) << i;
  }
  EXPECT_EQ(cn[2] & ~((1ULL << 2U) - 1ULL), 0ULL);

  // Empty tail (start_row == count) still clears trailing bits >= initial.
  uint64_t empty_nw = ~uint64_t{0};
  const LambScalar::Output eouts[] = {{&in, nullptr, cv.data(), &empty_nw}};
  EXPECT_EQ(RunStageTierC0(se_ps, &pass_all, eouts, nullptr, 64, 64, nullptr,
                           nullptr, nullptr, nullptr, {}, nullptr, 5),
            5U);
  EXPECT_EQ(empty_nw, 0x1fULL);
}

TEST(TierC0Test, ErrorOrderingAndArenaReuse) {
  // kPostLoop: row 5 fails in filter, row 2 passes filter and fails in project.
  const int64_t fden[] = {1, 1, 1, 1, 1, 0, 1};
  const int64_t pden[] = {1, 1, 0, 1, 1, 1, 1};
  const LambScalar filter{
      {{Kind::kImm, 0},
       {Kind::kInput, 0},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kDiv, 2},
       {Kind::kImm, 1},
       {Kind::kBinary, 2, 3, BO::kGreaterThan}},
      {},
      {},
      {},
      {10, 0}};
  const LambScalar proj{
      {{Kind::kImm, 0},
       {Kind::kInput, 0},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kDiv, 2}},
      {},
      {},
      {},
      {10}};
  const LambScalar* ps[] = {&proj};
  const LambScalar::Input fin{fden, nullptr};
  const LambScalar::Input pin{pden, nullptr};
  int64_t ov[7]{};
  uint64_t on[1]{};
  uint32_t lr[7]{};
  const LambScalar::Output outs[] = {{&pin, nullptr, ov, on}};
  uint64_t err_row = UINT64_MAX;

  EXPECT_EQ(RunStageTierC0(ps, &filter, outs, nullptr, 0, 7, &fin, nullptr, lr,
                           nullptr, {}, nullptr, 0, &err_row),
            UINT64_MAX);
  EXPECT_EQ(err_row, 2U);

  // kPerLane: row 0 SQL error must stop before row 1 fatal OOM in arena.
  const LambScalar len_upper{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kUpper, 1},
       {Kind::kCallBuiltin, 1, 0, {}, VT::kInt64, {}, SF::kLength, 1}}};
  const LambScalar* mixed[] = {&proj, &len_upper};
  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny_grant, coord.AcquireGrant(1));
  const int64_t den_err_first[] = {0, 2};
  const int64_t den_oom_first[] = {2, 0};
  const StringSlice slices[] = {MakeSlice("hello"), MakeSlice("world")};
  const uint64_t null_first = 1ULL;
  const uint64_t null_second = 2ULL;
  int64_t o0[2]{}, o1[2]{};
  uint64_t n0[1]{}, n1[1]{};

  {
    LambStageArena arena(&tiny_grant);
    const LambScalar::Input di{den_err_first, nullptr};
    const LambScalar::Input si{slices, &null_first};
    const LambScalar::Output mo[] = {{&di, nullptr, o0, n0},
                                     {&si, nullptr, o1, n1}};
    uint64_t er = UINT64_MAX;
    EXPECT_EQ(RunStageTierC0(mixed, nullptr, mo, nullptr, 0, 2, nullptr,
                             nullptr, nullptr, &arena, {}, nullptr, 0, &er),
              UINT64_MAX);
    EXPECT_EQ(er, 0U);
    EXPECT_TRUE(arena.GetStatus().ok());
    EXPECT_EQ(tiny_grant.UsedBytes(), 0U);
  }
  {
    LambStageArena arena(&tiny_grant);
    const LambScalar::Input di{den_oom_first, nullptr};
    const LambScalar::Input si{slices, &null_second};
    const LambScalar::Output mo[] = {{&di, nullptr, o0, n0},
                                     {&si, nullptr, o1, n1}};
    uint64_t er = UINT64_MAX;
    EXPECT_EQ(RunStageTierC0(mixed, nullptr, mo, nullptr, 0, 2, nullptr,
                             nullptr, nullptr, &arena, {}, nullptr, 0, &er),
              UINT64_MAX);
    EXPECT_EQ(er, 0U);
    EXPECT_EQ(arena.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }

  // FinishLane() reuses a single 4 KiB slab across 256 rows when output is
  // fixed-width (256 * 128B = 32 KiB > 8 KiB grant).
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, slab_grant, coord.AcquireGrant(8192));
  const std::string payload(128, 'a');
  std::vector<StringSlice> many(256, MakeSlice(payload));
  std::vector<int64_t> lens(256, 0);
  std::vector<uint64_t> lnulls(4, 0);
  const LambScalar::Input mi{many.data(), nullptr};
  const LambScalar::Output lo[] = {{&mi, nullptr, lens.data(), lnulls.data()}};
  const LambScalar* lu_ps[] = {&len_upper};
  LambStageArena reuse_arena(&slab_grant);
  ASSERT_EQ(RunStageTierC0(lu_ps, nullptr, lo, nullptr, 0, 256, nullptr,
                           nullptr, nullptr, &reuse_arena),
            256U);
  EXPECT_TRUE(reuse_arena.GetStatus().ok());
  EXPECT_EQ(lens[255], 128);
}

TEST(TierC0Test, NaryConcatGreatestAndLeast) {
  const std::string s0 = "hello_";
  const std::string s1 = "world_";
  const std::string s2 = "from_tier_";
  const std::string s3 = "c0!";
  const StringSlice c0[] = {MakeSlice(s0), MakeSlice(""), MakeSlice("x")};
  const StringSlice c1[] = {MakeSlice(s1), MakeSlice("only"), MakeSlice("y")};
  const StringSlice c2[] = {MakeSlice(s2), MakeSlice(""), MakeSlice("z")};
  const StringSlice c3[] = {MakeSlice(s3), MakeSlice(""), MakeSlice("w")};
  const uint64_t n2 = 1ULL << 2;
  const LambScalar::Input cins[] = {
      {c0, nullptr}, {c1, nullptr}, {c2, &n2}, {c3, nullptr}};
  const LambScalar concat4{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kInput, 1, 0, {}, VT::kVarChar},
       {Kind::kInput, 2, 0, {}, VT::kVarChar},
       {Kind::kInput, 3, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kConcat, 4}},
      {},
      {},
      {1, 2, 3}};
  ASSERT_TRUE(concat4.Valid());
  int64_t cov[3]{};
  uint64_t con[1]{};
  const LambScalar::Output couts[] = {{cins, nullptr, cov, con}};
  const LambScalar* cps[] = {&concat4};
  LambStageArena arena;

  ASSERT_EQ(RunStageTierC0(cps, nullptr, couts, nullptr, 0, 3, nullptr, nullptr,
                           nullptr, &arena),
            3U);

  EXPECT_EQ(std::bit_cast<const StringSlice*>(cov[0])->View(),
            "hello_world_from_tier_c0!");
  EXPECT_EQ(std::bit_cast<const StringSlice*>(cov[1])->View(), "only");
  EXPECT_TRUE(GetBit(con, 2));

  // kTooBigData when 4-way CONCAT total length exceeds UINT32_MAX, and verify
  // ISERROR does NOT catch kTooBigData. ConcatMany checks total length before
  // reading payload bytes, so a 4-byte prefix suffices.
  const char dummy[4] = {'a', 'b', 'c', 'd'};
  const StringSlice huge = StringSlice::MakePointer(dummy, 0x50000000U);
  const LambScalar::Input hins[] = {
      {&huge, nullptr}, {&huge, nullptr}, {&huge, nullptr}, {&huge, nullptr}};
  const LambScalar concat_iserr{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kInput, 1, 0, {}, VT::kVarChar},
       {Kind::kInput, 2, 0, {}, VT::kVarChar},
       {Kind::kInput, 3, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kConcat, 4},
       {Kind::kIsError, 4}},
      {},
      {},
      {1, 2, 3}};
  ASSERT_TRUE(concat_iserr.Valid());
  const LambScalar* hps[] = {&concat_iserr};
  int64_t hov[1]{};
  uint64_t hon[1]{};
  const LambScalar::Output houts[] = {{hins, nullptr, hov, hon}};
  LambStageArena harena;
  uint64_t herr = UINT64_MAX;
  EXPECT_EQ(RunStageTierC0(hps, nullptr, houts, nullptr, 0, 1, nullptr, nullptr,
                           nullptr, &harena, {}, nullptr, 0, &herr),
            UINT64_MAX);
  EXPECT_EQ(herr, 0U);
  EXPECT_EQ(harena.GetStatus().GetCode(), StatusCode::kTooBigData);

  // N-ary GREATEST / LEAST (arity = 4) with INT64, DOUBLE, NULL, NaN, -0.0.
  const double qnan = std::numeric_limits<double>::quiet_NaN();
  const double neg_nan = std::bit_cast<double>(0xfff8000000000009ULL);
  const double d0[] = {-0.0, 0.0, 1.0, qnan, 5.0};
  const double d1[] = {0.0, -0.0, neg_nan, 2.0, -3.0};
  const int64_t i2[] = {0, 0, 10, 3, 9};
  const double d3[] = {-0.0, 0.0, -5.0, 4.0, 2.5};
  const uint64_t n3 = 1ULL << 3;
  const LambScalar::Input gins[] = {
      {d0, nullptr}, {d1, nullptr}, {i2, nullptr}, {d3, &n3}};
  const LambScalar gl_prog{
      {{Kind::kInput, 0, 0, {}, VT::kDouble},
       {Kind::kInput, 1, 0, {}, VT::kDouble},
       {Kind::kInput, 2, 0, {}, VT::kInt64},
       {Kind::kInput, 3, 0, {}, VT::kDouble},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kDouble, {}, SF::kGreatest, 4},
       {Kind::kCallBuiltin, 0, 3, {}, VT::kDouble, {}, SF::kLeast, 4}},
      {4, 5},
      {},
      {1, 2, 3, 1, 2, 3}};
  ASSERT_TRUE(gl_prog.Valid());
  int64_t gv[5]{}, lv[5]{};
  uint64_t gn[1]{}, ln[1]{};
  const LambScalar::Output gouts[] = {{gins, nullptr, gv, gn},
                                      {nullptr, nullptr, lv, ln}};
  const LambScalar* gps[] = {&gl_prog};
  ASSERT_EQ(RunStageTierC0(gps, nullptr, gouts, nullptr, 0, 5, nullptr, nullptr,
                           nullptr, nullptr),
            5U);
  for (size_t r = 0; r < 5; ++r) {
    const std::vector<Value> args = {Value(d0[r]), Value(d1[r]), Value(i2[r]),
                                     GetBit(&n3, r) ? Value() : Value(d3[r])};
    ASSIGN_OR_ASSERT_FAIL(Value, eg, ExecuteFunction("greatest", args));
    ASSIGN_OR_ASSERT_FAIL(Value, el, ExecuteFunction("least", args));
    EXPECT_EQ(GetBit(gn, r), eg.IsNull()) << r;
    EXPECT_EQ(GetBit(ln, r), el.IsNull()) << r;
    if (!eg.IsNull()) {
      EXPECT_EQ(gv[r], std::bit_cast<int64_t>(eg.AsDouble())) << r;
    }
    if (!el.IsNull()) {
      EXPECT_EQ(lv[r], std::bit_cast<int64_t>(el.AsDouble())) << r;
    }
  }
  EXPECT_EQ(gv[0], std::bit_cast<int64_t>(-0.0));
  EXPECT_EQ(gv[1], std::bit_cast<int64_t>(0.0));
  EXPECT_TRUE(std::isnan(std::bit_cast<double>(gv[2])));
  EXPECT_TRUE(GetBit(gn, 3));

  const int64_t a0[] = {INT64_MIN, 5};
  const int64_t a1[] = {0, -2};
  const int64_t a2[] = {INT64_MAX, 9};
  const int64_t a3[] = {-7, 3};
  const uint64_t in1 = 1ULL << 1;
  const LambScalar::Input iins[] = {
      {a0, nullptr}, {a1, &in1}, {a2, nullptr}, {a3, nullptr}};
  const LambScalar igl{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kInput, 2},
       {Kind::kInput, 3},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, SF::kGreatest, 4},
       {Kind::kCallBuiltin, 0, 3, {}, VT::kInt64, {}, SF::kLeast, 4}},
      {4, 5},
      {},
      {1, 2, 3, 1, 2, 3}};
  ASSERT_TRUE(igl.Valid());
  int64_t igv[2]{}, ilv[2]{};
  uint64_t ign[1]{}, iln[1]{};
  const LambScalar::Output iouts[] = {{iins, nullptr, igv, ign},
                                      {nullptr, nullptr, ilv, iln}};
  const LambScalar* igps[] = {&igl};
  ASSERT_EQ(RunStageTierC0(igps, nullptr, iouts, nullptr, 0, 2, nullptr,
                           nullptr, nullptr, nullptr),
            2U);
  EXPECT_EQ(igv[0], INT64_MAX);
  EXPECT_EQ(ilv[0], INT64_MIN);
  EXPECT_TRUE(GetBit(ign, 1));
  EXPECT_TRUE(GetBit(iln, 1));
}

TEST(TierC0Test, AdditionalBuiltinsImmediatesAndUnaryBoolParity) {
  const int64_t a[] = {0, 1, 2, INT64_MAX, -5};
  const int64_t b[] = {1, 0, 1, 1, 3};
  const uint64_t na = 1ULL << 4;
  const LambScalar::Input ins[] = {{a, &na}, {b, nullptr}};
  const FrameRaw pf[] = {{ins, nullptr}};
  Inst not_nie{Kind::kNullIfError, 2, 0, {}, VT::kInt64};
  not_nie.predicate_result = true;
  Inst isf_nie{Kind::kNullIfError, 3, 0, {}, VT::kInt64};
  isf_nie.predicate_result = true;
  Inst isnf_nie{Kind::kNullIfError, 4, 0, {}, VT::kInt64};
  isnf_nie.predicate_result = true;
  Inst isnt_nie{Kind::kNullIfError, 5, 0, {}, VT::kInt64};
  isnt_nie.predicate_result = true;
  const LambScalar prog{
      {{Kind::kInput, 0},
       {Kind::kInput, 1},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kNot},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kIsFalse},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kIsNotFalse},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kIsNotTrue},
       not_nie,
       isf_nie,
       isnf_nie,
       isnt_nie,
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kSafeAdd, 2},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kSafeSubtract, 2},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kSafeMultiply, 2},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kInternalBitAnd, 2},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kInternalBitOr, 2},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kInternalBitXor, 2},
       {Kind::kCallBuiltin,
        0,
        1,
        {},
        VT::kInt64,
        {},
        SF::kInternalShiftLeft,
        2},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kMod, 2},
       {Kind::kNullIfError, 17},
       {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kIsNotNull}},
      {6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 18, 19}};
  ASSERT_TRUE(prog.Valid());
  const LambScalar* ps[] = {&prog};
  const auto r = RunAndCompareJit(ps, nullptr, pf, {}, nullptr, 5);
  ASSERT_EQ(r.count, 5U);
  EXPECT_EQ(r.values[0][0], 1);
  EXPECT_TRUE(GetBit(r.nulls[0].data(), 2));
  EXPECT_EQ(r.values[1][0], 1);
  EXPECT_EQ(r.values[1][4], 0);
  EXPECT_EQ(r.values[2][4], 1);
  EXPECT_EQ(r.values[3][4], 1);
  EXPECT_TRUE(GetBit(r.nulls[4].data(), 3));
  EXPECT_TRUE(GetBit(r.nulls[11].data(), 1));
  EXPECT_EQ(r.values[12][4], 0);

  // Slice builtins (STARTS_WITH, ENDS_WITH, STRPOS, SUBSTR 3-arg, TRIM,
  // REPLACE 3-arg) + kImm slice & kImm numeric + ROUND(double, 2) + DATE_DIFF.
  const StringSlice s_in[] = {MakeSlice("  hello_world  "), MakeSlice("abc")};
  const StringSlice s_pat[] = {MakeSlice("world"), MakeSlice("ab")};
  const StringSlice s_rep[] = {MakeSlice("c0"), MakeSlice("XY")};
  const int64_t pos[] = {3, 1};
  const int64_t len[] = {5, 2};
  const double dv[] = {3.14159, -2.71828};
  const int64_t d1[] = {10, 20};
  const int64_t d2[] = {3, 25};
  const uint64_t unit_null = 2ULL;
  const StringSlice units[] = {MakeSlice("day"), MakeSlice("")};
  const LambScalar::Input sins[] = {
      {s_in, nullptr}, {s_pat, nullptr}, {s_rep, nullptr},
      {pos, nullptr},  {len, nullptr},   {dv, nullptr},
      {d1, nullptr},   {d2, nullptr},    {units, &unit_null}};
  const FrameRaw spf[] = {{sins, nullptr}};
  int64_t imm_str_word = 0;
  std::memcpy(&imm_str_word, "hi!", 3);
  const LambScalar sprog{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kInput, 1, 0, {}, VT::kVarChar},
       {Kind::kInput, 2, 0, {}, VT::kVarChar},
       {Kind::kInput, 3, 0, {}, VT::kInt64},
       {Kind::kInput, 4, 0, {}, VT::kInt64},
       {Kind::kInput, 5, 0, {}, VT::kDouble},
       {Kind::kInput, 6, 0, {}, VT::kDate},
       {Kind::kInput, 7, 0, {}, VT::kDate},
       {Kind::kInput, 8, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kStartsWith, 2},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kEndsWith, 2},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kStrpos, 2},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kSubstr, 3},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kTrim, 1},
       {Kind::kCallBuiltin, 0, 2, {}, VT::kVarChar, {}, SF::kReplace, 3},
       {Kind::kCallBuiltin, 5, 4, {}, VT::kDouble, {}, SF::kRound, 2},
       {Kind::kCallBuiltin, 6, 4, {}, VT::kInt64, {}, SF::kDateDiff, 3},
       {Kind::kImm, 0, 3, {}, VT::kVarChar},
       {Kind::kImm, 1, 0, {}, VT::kNumeric}},
      {9, 10, 11, 12, 13, 14, 15, 16, 17, 18},
      {},
      {3, 4, 1, 2, 7, 8},
      {imm_str_word, 0, 1234, 2}};
  ASSERT_TRUE(sprog.Valid());
  const LambScalar* sps[] = {&sprog};
  const auto sr = RunAndCompareJit(sps, nullptr, spf, {}, nullptr, 2);
  ASSERT_EQ(sr.count, 2U);
  EXPECT_EQ(sr.values[0][1], 1);
  EXPECT_EQ(sr.values[2][0], 9);
  EXPECT_EQ(std::bit_cast<const StringSlice*>(sr.values[3][0])->View(),
            "hello");
  EXPECT_EQ(std::bit_cast<const StringSlice*>(sr.values[4][0])->View(),
            "hello_world");
  EXPECT_EQ(std::bit_cast<const StringSlice*>(sr.values[5][1])->View(), "XYc");
  EXPECT_EQ(sr.values[7][0], 7);
  EXPECT_EQ(sr.values[7][1], -5);
  EXPECT_EQ(std::bit_cast<const StringSlice*>(sr.values[8][0])->View(), "hi!");
  EXPECT_EQ(*std::bit_cast<const Numeric128*>(sr.values[9][0]),
            Numeric128::FromRaw(0, 1234, 2));
}

TEST(TierC0Test, LargeDagSpillsScratchToTileArena) {
  // 48 fixed-width ops * 64 lanes * 8B = 24 KiB > 16 KiB inline scratch.
  std::vector<Inst> code;
  code.push_back({Kind::kInput, 0});
  code.push_back({Kind::kImm, 0});
  uint32_t prev = 0;
  for (int i = 0; i < 48; ++i) {
    code.push_back({Kind::kBinary, prev, 1, BO::kAdd});
    prev = static_cast<uint32_t>(code.size() - 1U);
  }
  const LambScalar prog(std::move(code), {}, {}, {}, {1});
  ASSERT_TRUE(prog.Valid());
  std::vector<int64_t> xs(130);
  for (size_t i = 0; i < xs.size(); ++i) xs[i] = static_cast<int64_t>(i);
  const LambScalar::Input in{xs.data(), nullptr};
  const FrameRaw pf[] = {{&in, nullptr}};
  const LambScalar* ps[] = {&prog};

  const auto r = RunAndCompareJit(ps, nullptr, pf, {}, nullptr, xs.size());

  ASSERT_EQ(r.count, xs.size());
  EXPECT_EQ(r.values[0][129], 129 + 48);
}

TEST(TierC0Test, ExecuteStageAllFiveEncodingsAndNullRowIndex) {
  constexpr uint32_t kRows = 70;
  TileArena in_arena;

  // Col 0: kFlat narrow kI16 with a NULL at row 5.
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, w_flat,
      TileColumnWriter::BeginFlat(in_arena, VT::kInt64,
                                  PhysType{.kind = PhysTypeKind::kI16}, kRows,
                                  true, {.zero_null_bitmap = true}));
  for (uint32_t i = 0; i < kRows; ++i) {
    w_flat.DataAs<int16_t>()[i] = static_cast<int16_t>(i - 10);
  }
  w_flat.NullBitmap()[0] |= (1ULL << 5U);
  const TileColumnView c_flat = w_flat.Commit(kRows);

  // Col 1: kConst INT64 = 100.
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, c_const,
      TileColumnView::MakeConstValue(Value(int64_t{100}), kRows, in_arena));

  // Col 2: kDict VARCHAR (u16 codes, inline + >12B entries, NULL at row 3).
  const std::string d_long = "dictionary_entry_longer_than_12B";
  ASSIGN_OR_ASSERT_FAIL(StringSlice*, dvals,
                        in_arena.AllocTypedPadded<StringSlice>(3));
  dvals[0] = MakeSlice("aa");
  dvals[1] = MakeSlice(d_long);
  dvals[2] = MakeSlice("ccc");
  ASSIGN_OR_ASSERT_FAIL(uint16_t*, dcodes,
                        in_arena.AllocTypedPadded<uint16_t>(kRows));
  for (uint32_t i = 0; i < kRows; ++i) dcodes[i] = static_cast<uint16_t>(i % 3);
  ASSIGN_OR_ASSERT_FAIL(uint64_t*, dnull,
                        in_arena.AllocNullBitmap(kRows, true));
  dnull[0] |= (1ULL << 3U);
  TileColumnView c_dict;
  c_dict.data = dcodes;
  c_dict.null_bm = dnull;
  c_dict.phys_rows = kRows;
  c_dict.null_count = 1;
  c_dict.logical_type = VT::kVarChar;
  c_dict.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
  c_dict.encoding = TileEncoding::kDict;
  c_dict.repr = {.alignment = kTileAlignBytes,
                 .tail_padding_bytes = kTileTailPadBytes,
                 .slice_zero_padded = true};
  c_dict.meta.dict = {.values = dvals, .dict_size = 3, .code_bytes = 2};

  // Col 3: kRle INT64 with 3 runs: [0,20)=7, [20,25)=NULL, [25,70)=9.
  ASSIGN_OR_ASSERT_FAIL(int64_t*, rvals, in_arena.AllocTypedPadded<int64_t>(3));
  rvals[0] = 7;
  rvals[1] = 0;
  rvals[2] = 9;
  ASSIGN_OR_ASSERT_FAIL(uint32_t*, rends,
                        in_arena.AllocTypedPadded<uint32_t>(3));
  rends[0] = 20;
  rends[1] = 25;
  rends[2] = kRows;
  ASSIGN_OR_ASSERT_FAIL(uint64_t*, rnull, in_arena.AllocNullBitmap(3, true));
  rnull[0] = 1ULL << 1U;
  ASSIGN_OR_ASSERT_FAIL(uint64_t*, rrow_null,
                        in_arena.AllocNullBitmap(kRows, true));
  for (uint32_t r = 20; r < 25; ++r) rrow_null[0] |= uint64_t{1} << r;
  TileColumnView c_rle;
  c_rle.data = rvals;
  c_rle.null_bm = rrow_null;
  c_rle.phys_rows = kRows;
  c_rle.null_count = 5;
  c_rle.logical_type = VT::kInt64;
  c_rle.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_rle.encoding = TileEncoding::kRle;
  c_rle.repr = {.alignment = kTileAlignBytes};
  c_rle.meta.rle = {
      .run_ends = rends, .run_null_bm = rnull, .run_count = 3, .run_id = 1};

  // Col 4: kForBp LE INT64 (first_row = 2, bit_width = 5, base = 1000).
  std::vector<uint64_t> deltas(kRows + 2U);
  for (size_t i = 0; i < deltas.size(); ++i) deltas[i] = i % 31U;
  const std::vector<uint8_t> packed_le = PackBitsLe(deltas, 5);
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, pbuf_le,
                        in_arena.AllocTypedPadded<uint8_t>(packed_le.size()));
  std::memcpy(pbuf_le, packed_le.data(), packed_le.size());
  TileColumnView c_for_le;
  c_for_le.data = pbuf_le;
  c_for_le.phys_rows = kRows;
  c_for_le.logical_type = VT::kInt64;
  c_for_le.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_for_le.encoding = TileEncoding::kForBp;
  c_for_le.repr = {.alignment = kTileAlignBytes,
                   .tail_padding_bytes = kTileTailPadBytes};
  c_for_le.meta.for_bp = {
      .base = 1000,
      .first_row = 2,
      .packed_bytes = static_cast<uint32_t>(packed_le.size()),
      .bit_width = 5,
      .msb_first = false};

  // Col 5: kForBp MSB-first kDec64 (scale = 2, bit_width = 5, base = 500).
  const std::vector<uint8_t> packed_msb = PackBitsMsb(deltas, 5);
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, pbuf_msb,
                        in_arena.AllocTypedPadded<uint8_t>(packed_msb.size()));
  std::memcpy(pbuf_msb, packed_msb.data(), packed_msb.size());
  TileColumnView c_for_dec;
  c_for_dec.data = pbuf_msb;
  c_for_dec.phys_rows = kRows;
  c_for_dec.logical_type = VT::kNumeric;
  c_for_dec.phys_type = PhysType{.kind = PhysTypeKind::kDec64, .scale = 2};
  c_for_dec.encoding = TileEncoding::kForBp;
  c_for_dec.repr = {.alignment = kTileAlignBytes,
                    .tail_padding_bytes = kTileTailPadBytes};
  c_for_dec.meta.for_bp = {
      .base = 500,
      .first_row = 0,
      .packed_bytes = static_cast<uint32_t>(packed_msb.size()),
      .bit_width = 5,
      .msb_first = true};

  // Col 6: kConst NULL.
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, c_cnull,
      TileColumnView::MakeConstNull(
          VT::kInt64, PhysType{.kind = PhysTypeKind::kI64}, kRows, in_arena));

  TileView input;
  input.SetColumns(
      kRows, {c_flat, c_const, c_dict, c_rle, c_for_le, c_for_dec, c_cnull});
  ASSERT_TRUE(input.Valid());

  // Projections: (flat + const + rle + for_le), UPPER(dict), for_dec,
  // COALESCE(const, -1), (cnull IS NULL).
  const LambScalar p_sum{{{Kind::kInput, 0},
                          {Kind::kInput, 1},
                          {Kind::kInput, 2},
                          {Kind::kInput, 3},
                          {Kind::kBinary, 0, 1, BO::kAdd},
                          {Kind::kBinary, 4, 2, BO::kAdd},
                          {Kind::kBinary, 5, 3, BO::kAdd}}};
  const LambScalar p_upper{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kUpper, 1}}};
  const LambScalar p_dec{{{Kind::kInput, 0, 0, {}, VT::kNumeric}}};
  const LambScalar p_coal{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kCoalesce, 0, 1}},
      {},
      {},
      {},
      {-1}};
  const LambScalar p_isnull{
      {{Kind::kInput, 0}, {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kIsNull}}};
  const LambScalar* projs[] = {&p_sum, &p_upper, &p_dec, &p_coal, &p_isnull};
  const size_t s_sum[] = {0, 1, 3, 4};
  const size_t s_upper[] = {2};
  const size_t s_dec[] = {5};
  const size_t s_coal[] = {1};
  const size_t s_isnull[] = {6};
  const TierC0FrameBinding frames[] = {{s_sum, nullptr},
                                       {s_upper, nullptr},
                                       {s_dec, nullptr},
                                       {s_coal, nullptr},
                                       {s_isnull, nullptr}};
  const StageProgram stage = StageProgram::Build(nullptr, projs);

  TileArena out_arena;
  TierC0Result res;
  ASSERT_TRUE(
      ExecuteStageTierC0(stage, nullptr, projs, input, frames, out_arena, &res)
          .ok());

  ExpectL22Tile(res.tile);
  EXPECT_EQ(res.selected_rows, nullptr);
  EXPECT_EQ(res.selected_count, kRows);
  EXPECT_EQ(res.tile.Size(), kRows);
  EXPECT_EQ(res.tile.Col(3).null_bm, nullptr);
  EXPECT_EQ(res.tile.Col(3).null_count, 0U);
  EXPECT_EQ(res.tile.Col(4).null_bm, nullptr);
  EXPECT_EQ(res.tile.ValueAt(0, 0).AsInt64(), -10 + 100 + 7 + 1002);
  EXPECT_TRUE(res.tile.IsNull(0, 5));
  EXPECT_TRUE(res.tile.IsNull(0, 22));
  EXPECT_EQ(res.tile.ValueAt(0, 30).AsInt64(), 20 + 100 + 9 + (1000 + 32 % 31));
  EXPECT_EQ(res.tile.ValueAt(1, 1).AsStringView(),
            "DICTIONARY_ENTRY_LONGER_THAN_12B");
  EXPECT_TRUE(res.tile.IsNull(1, 3));
  EXPECT_EQ(res.tile.Col(2).phys_type.kind, PhysTypeKind::kBoxedValue);
  EXPECT_EQ(res.tile.ValueAt(2, 4).AsNumeric(), Numeric128::FromRaw(0, 504, 2));
  EXPECT_EQ(res.tile.ValueAt(4, 0).AsInt64(), 1);

  // Now attach a selection containing kNullRowIndex and out-of-order rows.
  const uint32_t sel[] = {30, kNullRowIndex, 1, 22, 0};
  input.SetSelection(sel, 5);
  TileArena sel_arena;
  TierC0Result sres;
  ASSERT_TRUE(
      ExecuteStageTierC0(stage, nullptr, projs, input, frames, sel_arena, &sres)
          .ok());

  ExpectL22Tile(sres.tile);
  ASSERT_EQ(sres.tile.Size(), 5U);
  EXPECT_EQ(sres.tile.ValueAt(0, 0).AsInt64(), 20 + 100 + 9 + 1001);
  EXPECT_TRUE(sres.tile.IsNull(0, 1));
  EXPECT_TRUE(sres.tile.IsNull(1, 1));
  EXPECT_TRUE(sres.tile.IsNull(2, 1));
  EXPECT_EQ(sres.tile.ValueAt(3, 1).AsInt64(), -1);
  EXPECT_EQ(sres.tile.ValueAt(3, 0).AsInt64(), 100);
  EXPECT_EQ(sres.tile.ValueAt(4, 1).AsInt64(), 1);
  EXPECT_TRUE(sres.tile.IsNull(0, 3));
}

TEST(TierC0Test, ExecuteStageValidationRowRefAndArenaRewind) {
  TileArena in_arena;
  ASSIGN_OR_ASSERT_FAIL(TileColumnWriter, w,
                        TileColumnWriter::BeginFlat(
                            in_arena, VT::kInt64,
                            PhysType{.kind = PhysTypeKind::kI64}, 4, false));
  w.DataAs<int64_t>()[0] = 2;
  w.DataAs<int64_t>()[1] = 4;
  w.DataAs<int64_t>()[2] = 0;
  w.DataAs<int64_t>()[3] = 5;
  const TileColumnView c_int = w.Commit(4);

  ASSIGN_OR_ASSERT_FAIL(uint32_t*, refs,
                        in_arena.AllocTypedPadded<uint32_t>(4));
  for (uint32_t i = 0; i < 4; ++i) refs[i] = i;
  TileColumnView c_ref;
  c_ref.data = refs;
  c_ref.phys_rows = 4;
  c_ref.logical_type = VT::kInt64;
  c_ref.phys_type = {.kind = PhysTypeKind::kRowRef,
                     .is_unsigned = true,
                     .byte_width = 4,
                     .aux = 1};
  c_ref.encoding = TileEncoding::kRowRef;
  c_ref.repr = {.alignment = kTileAlignBytes,
                .tail_padding_bytes = kTileTailPadBytes};
  c_ref.meta.row_ref = {.owner_id = 1, .ref_bytes = 4};

  TileView input;
  input.SetColumns(4, {c_int, c_ref});
  ASSERT_TRUE(input.Valid());

  const LambScalar div_lit{
      {{Kind::kFrameSlot, 0},
       {Kind::kInput, 0},
       {Kind::kCallBuiltin, 0, 1, {}, VT::kInt64, {}, SF::kDiv, 2}}};
  const LambScalar* projs[] = {&div_lit};
  const StageProgram stage = StageProgram::Build(nullptr, projs);
  const int64_t lit = 20;
  const size_t slot0[] = {0};
  const size_t slot1[] = {1};
  const size_t slot_oob[] = {9};

  TileArena out_arena;
  // Seed out_arena so we verify rollback restores a non-empty watermark.
  ASSIGN_OR_ASSERT_FAIL(void*, keep, out_arena.AllocPadded(128));
  (void)keep;
  const TileArena::Watermark before = out_arena.Mark();
  const size_t used_before = out_arena.UsedBytes();
  TierC0Result res;

  // Null out.
  const TierC0FrameBinding ok_fb[] = {{slot0, &lit}};
  EXPECT_EQ(ExecuteStageTierC0(stage, nullptr, projs, input, ok_fb, out_arena,
                               nullptr)
                .GetCode(),
            StatusCode::kInvalidArgument);

  // Unresolved kRowRef.
  const TierC0FrameBinding ref_fb[] = {{slot1, &lit}};
  EXPECT_EQ(
      ExecuteStageTierC0(stage, nullptr, projs, input, ref_fb, out_arena, &res)
          .GetCode(),
      StatusCode::kInvalidArgument);

  // Out-of-range slot.
  const TierC0FrameBinding oob_fb[] = {{slot_oob, &lit}};
  EXPECT_EQ(
      ExecuteStageTierC0(stage, nullptr, projs, input, oob_fb, out_arena, &res)
          .GetCode(),
      StatusCode::kInvalidArgument);

  // Missing literals.
  const TierC0FrameBinding nolit_fb[] = {{slot0, nullptr}};
  EXPECT_EQ(ExecuteStageTierC0(stage, nullptr, projs, input, nolit_fb,
                               out_arena, &res)
                .GetCode(),
            StatusCode::kInvalidArgument);

  // Invalid stage (empty).
  StageProgram bad_stage;
  EXPECT_EQ(ExecuteStageTierC0(bad_stage, nullptr, projs, input, ok_fb,
                               out_arena, &res)
                .GetCode(),
            StatusCode::kInvalidArgument);

  // Wrong frame count.
  EXPECT_EQ(
      ExecuteStageTierC0(stage, nullptr, projs, input, {}, out_arena, &res)
          .GetCode(),
      StatusCode::kInvalidArgument);

  // Runtime SQL error (row 2: 20 / 0) rewinds out_arena cleanly.
  const Status err_st =
      ExecuteStageTierC0(stage, nullptr, projs, input, ok_fb, out_arena, &res);
  EXPECT_FALSE(err_st.ok());
  EXPECT_EQ(res.error_row, 2U);
  EXPECT_EQ(res.tile.ColumnCount(), 0U);
  EXPECT_EQ(res.selected_rows, nullptr);
  EXPECT_EQ(out_arena.Mark(), before);
  EXPECT_EQ(out_arena.UsedBytes(), used_before);

  // Collated VARCHAR and unsigned INT64 rejected.
  ASSIGN_OR_ASSERT_FAIL(TileColumnView, c_u64,
                        TileColumnView::MakeConstValue(
                            Value(int64_t{1}).WithUnsigned(), 4, in_arena));
  TileView u_in;
  u_in.SetColumns(4, {c_u64});
  EXPECT_EQ(
      ExecuteStageTierC0(stage, nullptr, projs, u_in, ok_fb, out_arena, &res)
          .GetCode(),
      StatusCode::kInvalidArgument);

  Value ci_val(std::string("abc"));
  ci_val.SetCollation(static_cast<uint8_t>(Collation::kCaseInsensitive));
  ASSIGN_OR_ASSERT_FAIL(TileColumnView, c_ci,
                        TileColumnView::MakeConstValue(ci_val, 4, in_arena));
  TileView ci_in;
  ci_in.SetColumns(4, {c_ci});
  const LambScalar s_id{{{Kind::kInput, 0, 0, {}, VT::kVarChar}}};
  const LambScalar* s_ps[] = {&s_id};
  const StageProgram s_stage = StageProgram::Build(nullptr, s_ps);
  const TierC0FrameBinding s_fb[] = {{slot0, nullptr}};
  EXPECT_EQ(
      ExecuteStageTierC0(s_stage, nullptr, s_ps, ci_in, s_fb, out_arena, &res)
          .GetCode(),
      StatusCode::kInvalidArgument);
  EXPECT_EQ(out_arena.Mark(), before);
}

TEST(TierC0Test, ExecuteStageMultiRegionK5bAndExpandRejection) {
  constexpr uint32_t kRows = 1300;
  TileArena in_arena;
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, w,
      TileColumnWriter::BeginFlat(in_arena, VT::kInt64,
                                  PhysType{.kind = PhysTypeKind::kI64}, kRows,
                                  false));
  for (uint32_t i = 0; i < kRows; ++i) {
    w.DataAs<int64_t>()[i] = static_cast<int64_t>(i);
  }
  TileView input;
  input.SetColumns(kRows, {w.Commit(kRows)});

  const LambScalar filter{{{Kind::kInput, 0},
                           {Kind::kImm, 0},
                           {Kind::kBinary, 0, 1, BO::kModulo},
                           {Kind::kImm, 1},
                           {Kind::kBinary, 2, 3, BO::kEquals}},
                          {},
                          {},
                          {},
                          {10, 3}};
  const LambScalar proj{{{Kind::kInput, 0},
                         {Kind::kImm, 0},
                         {Kind::kBinary, 0, 1, BO::kMultiply}},
                        {},
                        {},
                        {},
                        {2}};
  const LambScalar* projs[] = {&proj};
  const LambScalar* all_frames[] = {&filter, &proj};
  const size_t in_cols[] = {0};
  StageProgram stage = StageProgram::Build(&filter, projs, in_cols);
  std::vector<StageOpPlanHint> hints(stage.ops.size());
  for (size_t i = 0; i < stage.ops.size(); ++i) {
    if (stage.ops[i].kind == StageProgram::OpKind::kProject) {
      hints[i].heavy_compute = true;
      hints[i].uses_k5b_window = true;
    }
  }
  StagePlanOptions popts;
  popts.filter_selectivity = Estimate<double>{0.10};
  popts.allow_wide_tiles = true;
  popts.op_hints = hints;
  PlanStageRegions(stage, all_frames, popts);
  ASSERT_TRUE(stage.rof_planned);
  ASSERT_GE(stage.regions.size(), 2U);
  bool saw_k5b = false;
  for (const auto& reg : stage.regions) {
    if (reg.uses_k5b_window) {
      saw_k5b = true;
      EXPECT_LE(reg.tile_rows, TileSizingOptions::kMaxNarrowTileRows);
    }
  }
  EXPECT_TRUE(saw_k5b);

  const size_t slot0[] = {0};
  const TierC0FrameBinding frames[] = {{slot0, nullptr}, {slot0, nullptr}};
  TileArena out_arena;
  TierC0Result res;
  ASSERT_TRUE(
      ExecuteStageTierC0(stage, &filter, projs, input, frames, out_arena, &res)
          .ok());

  ExpectL22Tile(res.tile);
  ASSERT_EQ(res.selected_count, 130U);
  ASSERT_EQ(res.tile.Size(), 130U);
  ExpectAlignedAndZeroTail(res.selected_rows, 130U * sizeof(uint32_t));
  for (uint32_t i = 0; i < 130U; ++i) {
    EXPECT_EQ(res.selected_rows[i], i * 10U + 3U);
    EXPECT_EQ(res.tile.ValueAt(0, i).AsInt64(),
              static_cast<int64_t>(i * 10U + 3U) * 2);
  }

  // Filter-only stage returning 0-column TileView + selected_rows.
  const StageProgram fstage = StageProgram::Build(&filter, {});
  const TierC0FrameBinding fframes[] = {{slot0, nullptr}};
  TierC0Result fres;
  ASSERT_TRUE(
      ExecuteStageTierC0(fstage, &filter, {}, input, fframes, out_arena, &fres)
          .ok());
  EXPECT_TRUE(fres.tile.Valid());
  EXPECT_EQ(fres.tile.ColumnCount(), 0U);
  EXPECT_EQ(fres.tile.Size(), 130U);
  EXPECT_EQ(fres.selected_count, 130U);

  // CutReason::kExpand must be rejected on scalar stages (both entry points).
  StageProgram expand_stage = StageProgram::Build(&filter, projs, in_cols);
  std::vector<StageOpPlanHint> ehints(expand_stage.ops.size());
  for (size_t i = 0; i < expand_stage.ops.size(); ++i) {
    if (expand_stage.ops[i].kind == StageProgram::OpKind::kProject) {
      ehints[i].expands_rows = true;
    }
  }
  StagePlanOptions eopts;
  eopts.op_hints = ehints;
  PlanStageRegions(expand_stage, all_frames, eopts);
  ASSERT_TRUE(expand_stage.ValidFor(&filter, projs));
  ASSERT_TRUE(std::ranges::any_of(expand_stage.regions, [](const auto& r) {
    return r.entry_cut == StageProgram::CutReason::kExpand;
  }));
  const TileArena::Watermark wm = out_arena.Mark();
  TierC0Result eres;
  EXPECT_EQ(ExecuteStageTierC0(expand_stage, &filter, projs, input, frames,
                               out_arena, &eres)
                .GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(out_arena.Mark(), wm);

  const LambScalar::Input raw_in{input.Col(0).data, nullptr};
  std::vector<int64_t> rv(kRows);
  std::vector<uint64_t> rn(NullWords(kRows));
  std::vector<uint32_t> rsel(kRows);
  const LambScalar::Output rout[] = {{&raw_in, nullptr, rv.data(), rn.data()}};
  EXPECT_EQ(RunStageTierC0(projs, &filter, rout, nullptr, 0, kRows, &raw_in,
                           nullptr, rsel.data(), nullptr, {}, &expand_stage),
            UINT64_MAX);

  // Also verify kGuardAssume fails closed on scalar Tier C0 stages.
  StageProgram guard_stage = StageProgram::Build(nullptr, projs);
  guard_stage.ops.insert(guard_stage.ops.begin(),
                         StageProgram::Op{
                             .kind = StageProgram::OpKind::kGuardAssume,
                             .regime = ErrorRegime::kStrict,
                             .domain_in = 0,
                             .domain_out = 0,
                         });
  const TierC0FrameBinding pframes[] = {{slot0, nullptr}};
  EXPECT_EQ(ExecuteStageTierC0(guard_stage, nullptr, projs, input, pframes,
                               out_arena, &eres)
                .GetCode(),
            StatusCode::kInvalidArgument);
  EXPECT_EQ(out_arena.Mark(), wm);
}

TEST(TierC0Test, ExecuteStageEmptyInputAndZeroMatches) {
  TileArena in_arena;
  ASSIGN_OR_ASSERT_FAIL(TileColumnWriter, w,
                        TileColumnWriter::BeginFlat(
                            in_arena, VT::kInt64,
                            PhysType{.kind = PhysTypeKind::kI64}, 0, false));
  TileView empty_in;
  empty_in.SetColumns(0, {w.Commit(0)});
  const LambScalar filter{{{Kind::kInput, 0},
                           {Kind::kImm, 0},
                           {Kind::kBinary, 0, 1, BO::kGreaterThan}},
                          {},
                          {},
                          {},
                          {1000}};
  const LambScalar proj{{{Kind::kInput, 0}}};
  const LambScalar* projs[] = {&proj};
  const StageProgram stage = StageProgram::Build(&filter, projs);
  const size_t slot0[] = {0};
  const TierC0FrameBinding frames[] = {{slot0, nullptr}, {slot0, nullptr}};
  TileArena out_arena;
  TierC0Result res;

  ASSERT_TRUE(ExecuteStageTierC0(stage, &filter, projs, empty_in, frames,
                                 out_arena, &res)
                  .ok());
  ExpectL22Tile(res.tile);
  EXPECT_EQ(res.tile.Size(), 0U);
  EXPECT_EQ(res.tile.ColumnCount(), 1U);
  EXPECT_EQ(res.selected_rows, nullptr);
  EXPECT_EQ(res.selected_count, 0U);

  ASSIGN_OR_ASSERT_FAIL(
      TileColumnView, c_one,
      TileColumnView::MakeConstValue(Value(int64_t{5}), 10, in_arena));
  TileView small_in;
  small_in.SetColumns(10, {c_one});
  ASSERT_TRUE(ExecuteStageTierC0(stage, &filter, projs, small_in, frames,
                                 out_arena, &res)
                  .ok());
  ExpectL22Tile(res.tile);
  EXPECT_EQ(res.tile.Size(), 0U);
  EXPECT_EQ(res.selected_rows, nullptr);
  EXPECT_EQ(res.selected_count, 0U);

  // kForBp with bit_width == 0 (constant base, data == nullptr) and out_arena
  // OOM rollback.
  TileColumnView c_for0;
  c_for0.data = nullptr;
  c_for0.phys_rows = 8;
  c_for0.logical_type = VT::kInt64;
  c_for0.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_for0.encoding = TileEncoding::kForBp;
  c_for0.repr = {.alignment = kTileAlignBytes,
                 .tail_padding_bytes = kTileTailPadBytes};
  c_for0.meta.for_bp = {.base = -42, .bit_width = 0};
  TileView for0_in;
  for0_in.SetColumns(8, {c_for0});
  const StageProgram pstage = StageProgram::Build(nullptr, projs);
  const TierC0FrameBinding pframes[] = {{slot0, nullptr}};
  ASSERT_TRUE(ExecuteStageTierC0(pstage, nullptr, projs, for0_in, pframes,
                                 out_arena, &res)
                  .ok());
  ExpectL22Tile(res.tile);
  EXPECT_EQ(res.tile.ValueAt(0, 7).AsInt64(), -42);

  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tight, coord.AcquireGrant(64));
  TileArena tight_arena(&tight);
  const TileArena::Watermark twm = tight_arena.Mark();
  EXPECT_EQ(ExecuteStageTierC0(pstage, nullptr, projs, for0_in, pframes,
                               tight_arena, &res)
                .GetCode(),
            StatusCode::kMemoryLimitExceeded);
  EXPECT_EQ(tight_arena.Mark(), twm);
  EXPECT_EQ(tight_arena.ChargedBytes(), 0U);
}

TEST(TierC0Test, LoweredInRangeAllFourBoundsAndCaseLutParity) {
  constexpr int64_t kMin = std::numeric_limits<int64_t>::min();
  constexpr int64_t kMax = std::numeric_limits<int64_t>::max();
  const std::array<int64_t, 8> probes = {kMin, kMin + 1, -1,       0,
                                         1,    2,        kMax - 1, kMax};
  constexpr size_t kRows = 70;
  std::vector<int64_t> xs(kRows);
  std::vector<uint64_t> nulls((kRows + 63) / 64, 0);
  for (size_t i = 0; i < kRows; ++i) {
    xs[i] = probes[i % probes.size()];
    if (i % 9 == 4) nulls[i >> 6] |= (uint64_t{1} << (i & 63U));
  }
  const LambScalar::Input in{xs.data(), nulls.data()};

  const std::array<std::pair<BinaryOperation, BinaryOperation>, 4> ops = {{
      {BinaryOperation::kGreaterThanEquals, BinaryOperation::kLessThanEquals},
      {BinaryOperation::kGreaterThanEquals, BinaryOperation::kLessThan},
      {BinaryOperation::kGreaterThan, BinaryOperation::kLessThanEquals},
      {BinaryOperation::kGreaterThan, BinaryOperation::kLessThan},
  }};
  for (const auto& [lo_op, hi_op] : ops) {
    LambScalar p{{{Kind::kInput, 0},
                  {Kind::kFrameSlot, 0, 0},
                  {Kind::kFrameSlot, 1, 1},
                  {Kind::kBinary, 0, 1, lo_op},
                  {Kind::kBinary, 0, 2, hi_op},
                  {Kind::kBinary, 3, 4, BinaryOperation::kAnd}}};
    (void)LowerLambScalarForExec(p);
    ASSERT_EQ(p.code.back().kind, Kind::kInRange);
    for (const auto& [lo, hi] : std::array<std::pair<int64_t, int64_t>, 3>{
             {{kMin, kMax}, {-1, 2}, {2, -1}}}) {
      const int64_t lits[2] = {lo, hi};
      const FrameRaw pf[] = {{&in, lits}};
      const LambScalar* ps[] = {&p};
      const auto r = RunAndCompareJit(ps, nullptr, pf, {}, nullptr, kRows);
      ASSERT_EQ(r.count, kRows);
    }
  }

  LambScalar case_p{{{Kind::kInput, 0},
                     {Kind::kImm, 0},
                     {Kind::kImm, 1},
                     {Kind::kImm, 2},
                     {Kind::kNull, 0},
                     {Kind::kImm, 3},
                     {Kind::kBinary, 0, 1, BinaryOperation::kEquals},
                     {Kind::kBinary, 0, 2, BinaryOperation::kEquals},
                     {Kind::kSelect, 7, 0},
                     {Kind::kSelect, 6, 2}},
                    {},
                    {},
                    {4, 5, 3, 8},
                    {-1, 2, 123456789, -55}};
  (void)LowerLambScalarForExec(case_p);
  ASSERT_EQ(case_p.code.back().kind, Kind::kCaseLut);
  const FrameRaw cpf[] = {{&in, nullptr}};
  const LambScalar* cps[] = {&case_p};
  const auto cr = RunAndCompareJit(cps, nullptr, cpf, {}, nullptr, kRows);
  ASSERT_EQ(cr.count, kRows);
  EXPECT_EQ(cr.values[0][2], 123456789);
  EXPECT_TRUE(GetBit(cr.nulls[0].data(), 5));
  EXPECT_FALSE(GetBit(cr.nulls[0].data(), 4));
  EXPECT_EQ(cr.values[0][4], -55);
}

TEST(TierC0Test, ClusteredFilterMaskReprBranchAndLoadStrategies) {
  constexpr uint32_t kRows = 320;  // 5 micro-tiles of 64 rows
  // Heavy kVarChar predicate written FIRST, cheap INT64 predicates SECOND/THIRD
  // (sharing kInput 0) so S1/S2 reorders cheap -> heavy with empty-mask gate.
  const LambScalar filter{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                           {Kind::kInput, 1, 0, {}, VT::kVarChar},
                           {Kind::kFrameSlot, 0, 0, {}, VT::kVarChar},
                           {Kind::kBinary, 1, 2, BO::kEquals, VT::kInt64},
                           {Kind::kImm, 0, 0, {}, VT::kInt64},
                           {Kind::kBinary, 0, 4, BO::kGreaterThan, VT::kInt64},
                           {Kind::kImm, 1, 0, {}, VT::kInt64},
                           {Kind::kBinary, 0, 6, BO::kLessThan, VT::kInt64},
                           {Kind::kBinary, 3, 5, BO::kAnd, VT::kInt64},
                           {Kind::kBinary, 8, 7, BO::kAnd, VT::kInt64}},
                          {},
                          {},
                          {},
                          {10, 100}};
  ASSERT_TRUE(filter.Valid());
  const auto ordered =
      PlanConjunctOrder(filter, static_cast<uint32_t>(filter.code.size() - 1));
  ASSERT_EQ(ordered.size(), 3U);
  EXPECT_EQ(ordered.back(), 3U);
  const auto clusters = PlanPredicateClusters(
      filter, AnalyzeLambScalar(filter, {.root_true_only = true}));
  EXPECT_EQ(clusters.cheap_simd_ids.size(), 2U);
  EXPECT_EQ(clusters.gated_heavy_ids.size(), 1U);
  EXPECT_TRUE(clusters.emit_empty_mask_check);

  TileArena in_arena;
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, wx,
      TileColumnWriter::BeginFlat(in_arena, VT::kInt64,
                                  PhysType{.kind = PhysTypeKind::kI64}, kRows,
                                  true, {.zero_null_bitmap = true}));
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, ws,
      TileColumnWriter::BeginFlat(in_arena, VT::kVarChar,
                                  PhysType{.kind = PhysTypeKind::kSlice16},
                                  kRows, true, {.zero_null_bitmap = true}));
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, wy,
      TileColumnWriter::BeginFlat(in_arena, VT::kInt64,
                                  PhysType{.kind = PhysTypeKind::kI64}, kRows,
                                  false));
  ASSIGN_OR_ASSERT_FAIL(
      TileColumnWriter, wz,
      TileColumnWriter::BeginFlat(in_arena, VT::kInt64,
                                  PhysType{.kind = PhysTypeKind::kI64}, kRows,
                                  true, {.zero_null_bitmap = true}));
  auto* xv = static_cast<int64_t*>(wx.Data());
  auto* sv = static_cast<StringSlice*>(ws.Data());
  auto* yv = static_cast<int64_t*>(wy.Data());
  auto* zv = static_cast<int64_t*>(wz.Data());
  uint64_t* xn = wx.NullBitmap();
  uint64_t* sn = ws.NullBitmap();
  uint64_t* zn = wz.NullBitmap();
  uint32_t x_nc = 0, s_nc = 0, z_nc = 0;
  auto set_null = [](uint64_t* bm, uint32_t r, uint32_t& nc) {
    bm[r >> 6U] |= uint64_t{1} << (r & 63U);
    ++nc;
  };
  const StringSlice ok_s = MakeSlice("ok");
  const StringSlice no_s = MakeSlice("no");
  std::vector<uint32_t> expected_rows;
  for (uint32_t r = 0; r < kRows; ++r) {
    yv[r] = static_cast<int64_t>(r) * 10;
    zv[r] = -static_cast<int64_t>(r);
    if (r % 11U == 0U) set_null(zn, r, z_nc);
    bool x_null = false;
    bool s_null = false;
    if (r < 64U) {
      // Tile 0: kEmpty (all rejected by cheap conjuncts; heavy skipped).
      xv[r] = (r == 0U) ? 200 : 5;
      sv[r] = ok_s;
      if (r == 3U) x_null = true;
    } else if (r < 128U) {
      // Tile 1: kRange [70, 90).
      xv[r] = (r >= 68U && r < 92U) ? 50 : 0;
      sv[r] = (r >= 70U && r < 90U) ? ok_s : no_s;
      if (r == 69U) s_null = true;
      if (r == 90U) x_null = true;
    } else if (r < 192U) {
      // Tile 2: kAll (all 64 pass).
      xv[r] = 42;
      sv[r] = ok_s;
    } else if (r < 256U) {
      // Tile 3: kRowListU16 (2 / 64 < 0.05).
      xv[r] = (r == 195U || r == 240U) ? 33 : 1;
      sv[r] = ok_s;
    } else {
      // Tile 4: kBitmask (~31% pass -> S5 kContiguousBulk on y, indexed on z).
      xv[r] = (r % 3U == 0U) ? 77 : 2;
      sv[r] = ok_s;
    }
    if (x_null) set_null(xn, r, x_nc);
    if (s_null) set_null(sn, r, s_nc);
    const bool s_ok = (r < 64U) || (r >= 70U && r < 90U) || (r >= 128U);
    if (!x_null && !s_null && xv[r] > 10 && xv[r] < 100 && s_ok) {
      expected_rows.push_back(r);
    }
  }
  TileView input;
  input.SetColumns(kRows, {wx.Commit(kRows, x_nc), ws.Commit(kRows, s_nc),
                           wy.Commit(kRows, 0), wz.Commit(kRows, z_nc)});
  ASSERT_TRUE(input.Valid());

  const LambScalar py{{{Kind::kInput, 0}}};
  const LambScalar pz{{{Kind::kInput, 0}}};
  const LambScalar* projs[] = {&py, &pz};
  const StageProgram stage = StageProgram::Build(&filter, projs);
  auto lit_ok = MakeTextFrame("ok");
  const size_t fs[] = {0, 1};
  const size_t ys[] = {2};
  const size_t zs[] = {3};
  const TierC0FrameBinding frames[] = {
      {fs, lit_ok.data()}, {ys, nullptr}, {zs, nullptr}};
  TileArena out_arena;
  TierC0Result res;

  ASSERT_TRUE(
      ExecuteStageTierC0(stage, &filter, projs, input, frames, out_arena, &res)
          .ok());

  ExpectL22Tile(res.tile);
  ASSERT_EQ(res.selected_count, expected_rows.size());
  for (size_t i = 0; i < expected_rows.size(); ++i) {
    const uint32_t r = expected_rows[i];
    EXPECT_EQ(res.selected_rows[i], r);
    EXPECT_EQ(res.tile.ValueAt(0, i).value.int_value,
              static_cast<int64_t>(r) * 10);
    if (r % 11U == 0U) {
      EXPECT_TRUE(res.tile.ValueAt(1, i).IsNull());
    } else {
      EXPECT_EQ(res.tile.ValueAt(1, i).value.int_value,
                -static_cast<int64_t>(r));
    }
  }

  // RunStageTierC0 parity on the same 5-tile clustered filter.
  const LambScalar::Input fins[] = {{xv, xn}, {sv, sn}};
  const LambScalar::Input yin{yv, nullptr};
  const LambScalar::Input zin{zv, zn};
  std::vector<int64_t> ry(kRows), rz(kRows);
  std::array<uint64_t, 5> rny{}, rnz{};
  std::vector<uint32_t> rsel(kRows);
  const LambScalar::Output routs[] = {{&yin, nullptr, ry.data(), rny.data()},
                                      {&zin, nullptr, rz.data(), rnz.data()}};
  ASSERT_EQ(RunStageTierC0(projs, &filter, routs, nullptr, 0, kRows, fins,
                           lit_ok.data(), rsel.data(), nullptr, {}, &stage),
            expected_rows.size());
  rsel.resize(expected_rows.size());
  EXPECT_EQ(rsel, expected_rows);

  // S4: dense non-null unmasked kSelect (kTrapFreeSelect) vs nullable arm
  // (kMaskedBranch), compared against JIT.
  const LambScalar sel_prog{{{Kind::kInput, 0},
                             {Kind::kImm, 0},
                             {Kind::kBinary, 0, 1, BO::kGreaterThan},
                             {Kind::kInput, 1},
                             {Kind::kInput, 2},
                             {Kind::kSelect, 2, 0}},
                            {},
                            {},
                            {3, 4},
                            {10}};
  ASSERT_TRUE(sel_prog.Valid());
  const LambScalar* sps[] = {&sel_prog};
  const LambScalar::Input dense_ins[] = {
      {xv, nullptr}, {yv, nullptr}, {zv, nullptr}};
  const FrameRaw dense_pf[] = {{dense_ins, nullptr}};
  const auto dr = RunAndCompareJit(sps, nullptr, dense_pf, {}, nullptr, 128);
  ASSERT_EQ(dr.count, 128U);
  for (size_t i = 0; i < 128U; ++i) {
    EXPECT_EQ(dr.values[0][i], xv[i] > 10 ? yv[i] : zv[i]);
  }
  const LambScalar::Input null_ins[] = {{xv, xn}, {yv, nullptr}, {zv, zn}};
  const FrameRaw null_pf[] = {{null_ins, nullptr}};
  const auto nr = RunAndCompareJit(sps, nullptr, null_pf, {}, nullptr, 128);
  ASSERT_EQ(nr.count, 128U);

  // S4: unmasked dense non-null mixed INT64/DOUBLE kSelect and kCoalesce must
  // convert INT64 -> DOUBLE via CopySlotLanes (never raw bit-copy).
  std::vector<double> dv(128);
  for (size_t i = 0; i < 128U; ++i) dv[i] = static_cast<double>(i) * 0.5 + 0.25;
  const LambScalar mix_sel{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                            {Kind::kImm, 0, 0, {}, VT::kInt64},
                            {Kind::kBinary, 0, 1, BO::kGreaterThan, VT::kInt64},
                            {Kind::kInput, 1, 0, {}, VT::kInt64},
                            {Kind::kInput, 2, 0, {}, VT::kDouble},
                            {Kind::kSelect, 2, 0, {}, VT::kDouble}},
                           {},
                           {},
                           {3, 4},
                           {10}};
  const LambScalar mix_coal{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                             {Kind::kInput, 1, 0, {}, VT::kDouble},
                             {Kind::kCoalesce, 0, 1, {}, VT::kDouble}}};
  ASSERT_TRUE(mix_sel.Valid());
  ASSERT_TRUE(mix_coal.Valid());
  const LambScalar* msps[] = {&mix_sel, &mix_coal};
  const LambScalar::Input ms_ins[] = {
      {xv, nullptr}, {yv, nullptr}, {dv.data(), nullptr}};
  const LambScalar::Input mc_ins[] = {{yv, nullptr}, {dv.data(), nullptr}};
  const FrameRaw mpf[] = {{ms_ins, nullptr}, {mc_ins, nullptr}};
  const auto mr = RunAndCompareJit(msps, nullptr, mpf, {}, nullptr, 128);
  ASSERT_EQ(mr.count, 128U);
  for (size_t i = 0; i < 128U; ++i) {
    const double exp_sel = xv[i] > 10 ? static_cast<double>(yv[i]) : dv[i];
    EXPECT_EQ(mr.values[0][i], std::bit_cast<int64_t>(exp_sel)) << "i=" << i;
    EXPECT_EQ(mr.values[1][i],
              std::bit_cast<int64_t>(static_cast<double>(yv[i])))
        << "i=" << i;
  }

  // Throwing LHS `(100 % d) > 0 AND x > 10` must NOT be flattened/reordered
  // even at >= kWordLanes (64 rows).
  const LambScalar err_flt{{{Kind::kInput, 0},
                            {Kind::kInput, 1},
                            {Kind::kImm, 0},
                            {Kind::kBinary, 2, 1, BO::kModulo},
                            {Kind::kImm, 1},
                            {Kind::kBinary, 3, 4, BO::kGreaterThan},
                            {Kind::kImm, 2},
                            {Kind::kBinary, 0, 6, BO::kGreaterThan},
                            {Kind::kBinary, 5, 7, BO::kAnd}},
                           {},
                           {},
                           {},
                           {100, 0, 10}};
  ASSERT_TRUE(err_flt.Valid());
  EXPECT_EQ(
      PlanConjunctOrder(err_flt, static_cast<uint32_t>(err_flt.code.size() - 1))
          .size(),
      1U);
  std::vector<int64_t> ex(64, 0), ed(64, 3);
  ed[5] = 0;
  const LambScalar::Input efins[] = {{ex.data(), nullptr},
                                     {ed.data(), nullptr}};
  std::vector<uint32_t> esel(64);
  uint64_t err_row = UINT64_MAX;
  EXPECT_EQ(RunStageTierC0({}, &err_flt, {}, nullptr, 0, 64, efins, nullptr,
                           esel.data(), nullptr, {}, nullptr, 0, &err_row),
            UINT64_MAX);
  EXPECT_EQ(err_row, 5U);
}

TEST(TierC0Test, FastLanesForBpTileFilterAndProjection) {
  auto pack_fl = [](std::span<const uint64_t, fastlanes::kTileSize> deltas,
                    uint8_t bw) -> std::vector<uint8_t> {
    std::vector<uint8_t> buf(fastlanes::TileByteSize(bw), 0);
    if (bw == 64U) {
      for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
        const uint64_t le = htole64(deltas[i]);
        std::memcpy(buf.data() + (i * 8U), &le, sizeof(le));
      }
    } else {
      fastlanes::PackTile1024U64(deltas.data(), bw, buf.data());
    }
    return buf;
  };

  std::array<uint64_t, fastlanes::kTileSize> d10{}, d64{};
  for (size_t i = 0; i < fastlanes::kTileSize; ++i) {
    d10[i] = (i * 11U + 3U) & 1023U;
    d64[i] = (i % 2U == 0U) ? (uint64_t{i} * 1000000007ULL)
                            : (UINT64_MAX - uint64_t{i});
  }
  const auto buf10 = pack_fl(d10, 10);
  const auto buf64 = pack_fl(d64, 64);
  constexpr uint32_t kFirst = 5;
  constexpr uint32_t kRows = 48;
  uint64_t null_bm = (uint64_t{1} << 2) | (uint64_t{1} << 17);

  TileColumnView c0;
  c0.data = buf10.data();
  c0.null_bm = &null_bm;
  c0.phys_rows = kRows;
  c0.null_count = 2;
  c0.logical_type = VT::kInt64;
  c0.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c0.encoding = TileEncoding::kForBp;
  c0.meta.for_bp = TileForBpMeta{
      .base = 100,
      .first_row = kFirst,
      .packed_bytes = static_cast<uint32_t>(buf10.size()),
      .bit_width = 10,
      .fastlanes = true,
      .stride = 3,
  };

  TileColumnView c1;
  c1.data = buf64.data();
  c1.phys_rows = kRows;
  c1.logical_type = VT::kInt64;
  c1.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c1.encoding = TileEncoding::kForBp;
  c1.meta.for_bp = TileForBpMeta{
      .base = 0,
      .first_row = kFirst,
      .packed_bytes = static_cast<uint32_t>(buf64.size()),
      .bit_width = 64,
      .fastlanes = true,
  };

  TileView tile;
  tile.SetColumns(kRows, {c0, c1});
  ASSERT_TRUE(tile.Valid());

  const LambScalar flt({{Kind::kInput, 0},
                        {Kind::kImm, 0},
                        {Kind::kBinary, 0, 1, BO::kGreaterThan}},
                       {}, {}, {}, {1500});
  const LambScalar proj0(
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, BO::kAdd}}, {},
      {}, {}, {7});
  const LambScalar proj1({{Kind::kInput, 0}});
  const LambScalar* progs[] = {&proj0, &proj1};
  const size_t flt_cols[] = {0};
  const size_t proj0_cols[] = {0};
  const size_t proj1_cols[] = {1};
  const TierC0FrameBinding frames[] = {
      {flt_cols, nullptr},
      {proj0_cols, nullptr},
      {proj1_cols, nullptr},
  };
  const StageProgram stage = StageProgram::Build(&flt, progs);
  ASSERT_TRUE(stage.ValidFor(&flt, progs));

  TileArena out_arena;
  TierC0Result res;
  const Status st =
      ExecuteStageTierC0(stage, &flt, progs, tile, frames, out_arena, &res);

  ASSERT_TRUE(st.ok());
  ExpectL22Tile(res.tile);
  ASSERT_EQ(res.tile.ColumnCount(), 2U);
  std::vector<std::pair<int64_t, int64_t>> want;
  for (uint32_t r = 0; r < kRows; ++r) {
    if (r == 2U || r == 17U) continue;
    const int64_t v0 = 100 + static_cast<int64_t>(d10[kFirst + r] * 3ULL);
    const auto v1 = static_cast<int64_t>(d64[kFirst + r]);
    if (v0 > 1500) want.emplace_back(v0 + 7, v1);
  }
  ASSERT_EQ(res.selected_count, want.size());
  ASSERT_EQ(res.tile.Size(), want.size());
  for (size_t i = 0; i < want.size(); ++i) {
    EXPECT_EQ(res.tile.ValueAt(0, i).AsInt64(), want[i].first);
    EXPECT_EQ(res.tile.ValueAt(1, i).AsInt64(), want[i].second);
  }
}

TEST(TierC0Test, CodecStageDictLutOrderPreservationAndLazyErrorObservation) {
  constexpr uint32_t kRows = 96;
  TileArena in_arena;

  // Ordered 4-entry kDict INT64 column; entry 0 == 0 is UNREFERENCED in `codes`
  // so `100 % col` must NOT error unless an active row references code 0.
  ASSIGN_OR_ASSERT_FAIL(int64_t*, dvals,
                        in_arena.AllocTypedPadded<int64_t>(4U));
  dvals[0] = 0;
  dvals[1] = 2;
  dvals[2] = 5;
  dvals[3] = 10;
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, codes,
                        in_arena.AllocTypedPadded<uint8_t>(kRows));
  for (uint32_t r = 0; r < kRows; ++r) {
    codes[r] = static_cast<uint8_t>(1U + (r % 3U));
  }
  ASSIGN_OR_ASSERT_FAIL(uint64_t*, nbm, in_arena.AllocNullBitmap(kRows, true));
  nbm[0] = (uint64_t{1} << 4) | (uint64_t{1} << 29);
  codes[4] = 0U;
  codes[29] = 0U;

  TileColumnView c_dict;
  c_dict.data = codes;
  c_dict.null_bm = nbm;
  c_dict.phys_rows = kRows;
  c_dict.null_count = 2U;
  c_dict.logical_type = VT::kInt64;
  c_dict.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_dict.encoding = TileEncoding::kDict;
  c_dict.repr = {.alignment = kTileAlignBytes,
                 .tail_padding_bytes = kTileTailPadBytes};
  c_dict.meta.dict = TileDictMeta{
      .values = dvals,
      .dict_size = 4U,
      .code_bytes = 1U,
      .ordered = true,
      .dict_id = 77ULL,
      .gen = 3ULL,
  };

  // Ordered kRle column with 3 runs (run 0 == 0, run 1 == 3, run 2 == 7).
  ASSIGN_OR_ASSERT_FAIL(int64_t*, rvals,
                        in_arena.AllocTypedPadded<int64_t>(3U));
  rvals[0] = 0;
  rvals[1] = 3;
  rvals[2] = 7;
  ASSIGN_OR_ASSERT_FAIL(uint32_t*, rends,
                        in_arena.AllocTypedPadded<uint32_t>(3U));
  rends[0] = 32U;
  rends[1] = 64U;
  rends[2] = kRows;
  TileColumnView c_rle;
  c_rle.data = rvals;
  c_rle.phys_rows = kRows;
  c_rle.logical_type = VT::kInt64;
  c_rle.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_rle.encoding = TileEncoding::kRle;
  c_rle.repr = {.alignment = kTileAlignBytes,
                .tail_padding_bytes = kTileTailPadBytes};
  c_rle.meta.rle = {.run_ends = rends, .run_count = 3U, .run_id = 42ULL};

  // kConst column equal to 10.
  ASSIGN_OR_ASSERT_FAIL(int64_t*, cval, in_arena.AllocTypedPadded<int64_t>(1U));
  cval[0] = 10;
  TileColumnView c_const;
  c_const.data = cval;
  c_const.phys_rows = kRows;
  c_const.logical_type = VT::kInt64;
  c_const.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_const.encoding = TileEncoding::kConst;
  c_const.repr = {.alignment = kTileAlignBytes,
                  .tail_padding_bytes = kTileTailPadBytes};

  TileView input;
  input.SetColumns(kRows, {c_dict, c_rle, c_const});
  ASSERT_TRUE(input.Valid());

  // 1. Unfiltered projections over kDict:
  //    - DATE_FROM_UNIX_DATE(c_dict): injective + kAsc -> emits ordered kDict!
  //    - identity(c_dict): injective + kAsc -> emits ordered kDict!
  //    - -c_dict: non-order-preserving -> emits unordered kDict!
  //    - c_const * 3: C2 uniform hoist!
  const LambScalar p_id{{{Kind::kInput, 0, 0, {}, VT::kInt64}}};
  const LambScalar p_neg{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                          {Kind::kUnary, 0, 0, {}, VT::kInt64, UO::kMinus}}};
  const LambScalar p_const{{{Kind::kInput, 0},
                            {Kind::kImm, 0},
                            {Kind::kBinary, 0, 1, BO::kMultiply}},
                           {},
                           {},
                           {},
                           {3}};
  const LambScalar* projs1[] = {&p_id, &p_neg, &p_const};
  const size_t s0[] = {0};
  const size_t s2[] = {2};
  const TierC0FrameBinding f1[] = {{s0, nullptr}, {s0, nullptr}, {s2, nullptr}};
  const StageProgram st1 = StageProgram::Build(nullptr, projs1);

  TileArena out_arena1;
  TierC0Result res1;
  ASSERT_TRUE(
      ExecuteStageTierC0(st1, nullptr, projs1, input, f1, out_arena1, &res1)
          .ok());

  ExpectL22Tile(res1.tile);
  ASSERT_EQ(res1.tile.Size(), kRows);
  EXPECT_EQ(res1.tile.Col(0).encoding, TileEncoding::kDict);
  EXPECT_TRUE(res1.tile.Col(0).meta.dict.ordered);
  EXPECT_EQ(res1.tile.Col(0).meta.dict.dict_id, 77ULL);
  EXPECT_EQ(res1.tile.Col(1).encoding, TileEncoding::kDict);
  EXPECT_FALSE(res1.tile.Col(1).meta.dict.ordered);
  EXPECT_NE(res1.tile.Col(1).meta.dict.dict_id, 77ULL);
  for (uint32_t r = 0; r < kRows; ++r) {
    if (r == 4U || r == 29U) {
      EXPECT_TRUE(res1.tile.IsNull(0, r));
      EXPECT_TRUE(res1.tile.IsNull(1, r));
    } else {
      const int64_t v = dvals[codes[r]];
      EXPECT_EQ(res1.tile.ValueAt(0, r).AsInt64(), v);
      EXPECT_EQ(res1.tile.ValueAt(1, r).AsInt64(), -v);
    }
    EXPECT_EQ(res1.tile.ValueAt(2, r).AsInt64(), 30);
  }

  // 2. C4 dict filter LUT with unreferenced failing entry (code 0 == 0):
  //    `(100 % c_dict) >= 0` succeeds when code 0 is unreferenced, and reports
  //    exact `error_row` when an active non-NULL row references code 0.
  const LambScalar flt_mod{{{Kind::kImm, 0},
                            {Kind::kInput, 0},
                            {Kind::kBinary, 0, 1, BO::kModulo},
                            {Kind::kImm, 1},
                            {Kind::kBinary, 2, 3, BO::kGreaterThanEquals}},
                           {},
                           {},
                           {},
                           {100, 0}};
  const StageProgram st_flt = StageProgram::Build(&flt_mod, {});
  const TierC0FrameBinding f_flt[] = {{s0, nullptr}};
  TileArena out_arena2;
  TierC0Result res2;
  ASSERT_TRUE(
      ExecuteStageTierC0(st_flt, &flt_mod, {}, input, f_flt, out_arena2, &res2)
          .ok());
  EXPECT_EQ(res2.selected_count, kRows - 2U);

  // Now reference code 0 on active row 17 -> must fail with exact error_row=17.
  codes[17] = 0U;
  TileArena out_arena3;
  TierC0Result res3;
  EXPECT_FALSE(
      ExecuteStageTierC0(st_flt, &flt_mod, {}, input, f_flt, out_arena3, &res3)
          .ok());
  EXPECT_EQ(res3.error_row, 17U);
  codes[17] = 2U;

  // 3. C2 RLE run-level hoisting with selection (including kNullRowIndex) that
  //    skips run 0 (value 0), so `100 % c_rle` must NOT error on skipped run 0!
  const size_t s1[] = {1};
  const LambScalar p_rle_mod{
      {{Kind::kImm, 0}, {Kind::kInput, 0}, {Kind::kBinary, 0, 1, BO::kModulo}},
      {},
      {},
      {},
      {100}};
  const LambScalar* projs_rle[] = {&p_rle_mod};
  const TierC0FrameBinding f_rle[] = {{s1, nullptr}};
  const StageProgram st_rle = StageProgram::Build(nullptr, projs_rle);
  const uint32_t sel_skip_run0[] = {32U, kNullRowIndex, 40U, 64U, 95U};
  input.SetSelection(sel_skip_run0, 5U);

  TileArena out_arena4;
  TierC0Result res4;
  ASSERT_TRUE(ExecuteStageTierC0(st_rle, nullptr, projs_rle, input, f_rle,
                                 out_arena4, &res4)
                  .ok());

  ExpectL22Tile(res4.tile);
  ASSERT_EQ(res4.tile.Size(), 5U);
  EXPECT_EQ(res4.tile.ValueAt(0, 0).AsInt64(), 100 % 3);
  EXPECT_TRUE(res4.tile.IsNull(0, 1));
  EXPECT_EQ(res4.tile.ValueAt(0, 2).AsInt64(), 100 % 3);
  EXPECT_EQ(res4.tile.ValueAt(0, 3).AsInt64(), 100 % 7);
  EXPECT_EQ(res4.tile.ValueAt(0, 4).AsInt64(), 100 % 7);

  // 4. B4 regression: untracked dict (dict_id != 0, gen == 0) must NOT be
  //    promoted into (dict_id, 1); identity projection must mint a fresh
  //    dict_id with gen == 1.
  {
    TileColumnView c_untracked = c_dict;
    c_untracked.meta.dict.dict_id = 77ULL;
    c_untracked.meta.dict.gen = 0ULL;
    TileView in_untracked;
    in_untracked.SetColumns(kRows, {c_untracked});
    ASSERT_TRUE(in_untracked.Valid());
    const LambScalar* id_projs[] = {&p_id};
    const TierC0FrameBinding f_id[] = {{s0, nullptr}};
    const StageProgram st_id = StageProgram::Build(nullptr, id_projs);
    TileArena out_arena_u;
    TierC0Result res_u;

    ASSERT_TRUE(ExecuteStageTierC0(st_id, nullptr, id_projs, in_untracked, f_id,
                                   out_arena_u, &res_u)
                    .ok());

    ExpectL22Tile(res_u.tile);
    EXPECT_EQ(res_u.tile.Col(0).encoding, TileEncoding::kDict);
    EXPECT_NE(res_u.tile.Col(0).meta.dict.dict_id, 0ULL);
    EXPECT_NE(res_u.tile.Col(0).meta.dict.dict_id, 77ULL);
    EXPECT_EQ(res_u.tile.Col(0).meta.dict.gen, 1ULL);
  }

  // 5. B3 regression: unreferenced fatal/kCorrupt kDict entry must NEVER abort
  //    ExecuteStageTierC0 speculatively; referencing it on active row 13 must
  //    report kCorrupt with exact error_row == 13.
  {
    // CASE WHEN col == 0 THEN LENGTH($bad_frame_slot_str) ELSE col END
    // (HasFatal == false because LENGTH only reads view; literals[0] = -1
    // triggers kCorrupt when evaluated on entry 0).
    LambScalar p_corrupt_arm;
    p_corrupt_arm.code = {
        {Kind::kInput, 0},
        {Kind::kImm, 0},
        {Kind::kBinary, 0, 1, BO::kEquals},
        LambScalar::Inst::MakeMask(LambScalar::MaskOp::kIsTrue, 2),
        {Kind::kFrameSlot, 0, 0, {}, VT::kVarChar},
        {Kind::kCallBuiltin,
         4,
         0,
         {},
         VT::kInt64,
         {},
         ScalarFunctionId::kLength,
         1},
        {Kind::kSelect, 2, 0},
    };
    p_corrupt_arm.masks = {0, 0, 0, 0, 4, 4, 0};
    p_corrupt_arm.extra_operands = {5, 0};
    p_corrupt_arm.imm_words = {0};
    p_corrupt_arm.SyncSlotCounts();
    ASSERT_TRUE(p_corrupt_arm.Valid());

    const int64_t bad_lits[] = {-1};
    const LambScalar* projs_b3[] = {&p_corrupt_arm};
    const TierC0FrameBinding f_b3[] = {{s0, bad_lits}};
    const StageProgram st_b3 = StageProgram::Build(nullptr, projs_b3);
    TileView in_b3;
    in_b3.SetColumns(kRows, {c_dict});
    ASSERT_TRUE(in_b3.Valid());
    TileArena out_arena_b3;
    TierC0Result res_b3;

    ASSERT_TRUE(ExecuteStageTierC0(st_b3, nullptr, projs_b3, in_b3, f_b3,
                                   out_arena_b3, &res_b3)
                    .ok());

    ExpectL22Tile(res_b3.tile);
    for (uint32_t r = 0; r < kRows; ++r) {
      if (r == 4U || r == 29U) {
        EXPECT_TRUE(res_b3.tile.IsNull(0, r));
      } else {
        EXPECT_EQ(res_b3.tile.ValueAt(0, r).AsInt64(), dvals[codes[r]]);
      }
    }

    // Now reference code 0 on active row 13 -> must fail with kCorrupt @ 13.
    codes[13] = 0U;
    TileArena out_arena_b3_err;
    TierC0Result res_b3_err;
    const Status st = ExecuteStageTierC0(st_b3, nullptr, projs_b3, in_b3, f_b3,
                                         out_arena_b3_err, &res_b3_err);
    EXPECT_EQ(st.GetCode(), StatusCode::kCorrupt);
    EXPECT_EQ(res_b3_err.error_row, 13U);
    codes[13] = 2U;
  }

  // 6. B2/C6 regression: direct pinned kInput slice passthrough forwards
  //    BufferPins zero-copy (surviving input destruction), whereas arena-backed
  //    slice outputs copy into out_arena without forwarding input pins.
  {
    const std::string long_a = "pinned_long_slice_payload_alpha_0123456789";
    const std::string long_b = "pinned_long_slice_payload_beta__9876543210";
    const char* ptr_a = nullptr;
    TileArena out_arena_fwd;
    TierC0Result res_fwd;
    TileArena out_arena_copy;
    TierC0Result res_copy;

    {
      TileArena src_arena;
      ASSIGN_OR_ASSERT_FAIL(
          TileColumnWriter, sw,
          TileColumnWriter::BeginFlat(src_arena, VT::kVarChar,
                                      PhysType{.kind = PhysTypeKind::kSlice16},
                                      2U, /*may_have_nulls=*/false));
      ASSIGN_OR_ASSERT_FAIL(StringSlice, sa, src_arena.StoreSlice(long_a));
      ASSIGN_OR_ASSERT_FAIL(StringSlice, sb, src_arena.StoreSlice(long_b));
      sw.DataAs<StringSlice>()[0] = sa;
      sw.DataAs<StringSlice>()[1] = sb;
      ptr_a = sa.Data();

      TileView pinned_in;
      pinned_in.SetColumns(2U, {sw.Commit(2U, 0U)});
      ASSIGN_OR_ASSERT_FAIL(BufferPin, src_pin, src_arena.FreezeToPin());
      pinned_in.AddPin(std::move(src_pin));
      ASSERT_TRUE(pinned_in.Valid());
      ASSERT_EQ(pinned_in.Pins().size(), 1U);

      const LambScalar p_str_id{{{Kind::kInput, 0, 0, {}, VT::kVarChar}}};
      const LambScalar* fwd_projs[] = {&p_str_id};
      const TierC0FrameBinding f_s0[] = {{s0, nullptr}};
      const StageProgram st_fwd = StageProgram::Build(nullptr, fwd_projs);
      ASSERT_TRUE(ExecuteStageTierC0(st_fwd, nullptr, fwd_projs, pinned_in,
                                     f_s0, out_arena_fwd, &res_fwd)
                      .ok());

      const LambScalar p_str_upper{{{Kind::kInput, 0, 0, {}, VT::kVarChar},
                                    {Kind::kCallBuiltin,
                                     0,
                                     0,
                                     {},
                                     VT::kVarChar,
                                     {},
                                     ScalarFunctionId::kUpper,
                                     1}}};
      const LambScalar* copy_projs[] = {&p_str_upper};
      const StageProgram st_copy = StageProgram::Build(nullptr, copy_projs);
      ASSERT_TRUE(ExecuteStageTierC0(st_copy, nullptr, copy_projs, pinned_in,
                                     f_s0, out_arena_copy, &res_copy)
                      .ok());

      // #681 nit (1): scalar-only projection over pinned TLCS slice must NOT
      // retain input BufferPins on the scalar output tile.
      const LambScalar p_str_len{{{Kind::kInput, 0, 0, {}, VT::kVarChar},
                                  {Kind::kCallBuiltin,
                                   0,
                                   0,
                                   {},
                                   VT::kInt64,
                                   {},
                                   ScalarFunctionId::kLength,
                                   1}}};
      const LambScalar* len_projs[] = {&p_str_len};
      const StageProgram st_len = StageProgram::Build(nullptr, len_projs);
      TileArena out_arena_len;
      TierC0Result res_len;
      ASSERT_TRUE(ExecuteStageTierC0(st_len, nullptr, len_projs, pinned_in,
                                     f_s0, out_arena_len, &res_len)
                      .ok());
      EXPECT_TRUE(res_len.tile.Pins().empty());
      EXPECT_EQ(res_len.tile.ValueAt(0, 0).AsInt64(),
                static_cast<int64_t>(long_a.size()));
    }  // `pinned_in` and `src_arena` are now destroyed.

    ExpectL22Tile(res_fwd.tile);
    EXPECT_EQ(res_fwd.tile.Pins().size(), 1U);
    const auto* fwd_slices =
        static_cast<const StringSlice*>(res_fwd.tile.Col(0).data);
    EXPECT_EQ(fwd_slices[0].Data(), ptr_a);
    EXPECT_EQ(fwd_slices[0].View(), long_a);
    EXPECT_EQ(fwd_slices[1].View(), long_b);

    ExpectL22Tile(res_copy.tile);
    EXPECT_TRUE(res_copy.tile.Pins().empty());
    const auto* copy_slices =
        static_cast<const StringSlice*>(res_copy.tile.Col(0).data);
    EXPECT_NE(copy_slices[0].Data(), ptr_a);
    EXPECT_EQ(copy_slices[0].View(),
              "PINNED_LONG_SLICE_PAYLOAD_ALPHA_0123456789");
  }
}

TEST(TierC0Test, NeriSchneiderDateAndTimeExtractParity) {
  constexpr size_t kRows = 70;
  std::vector<int64_t> dates(kRows);
  std::vector<int64_t> times(kRows);
  const std::array<int64_t, 8> edge_dates = {
      kDateMinDays, -719161, -365, -1, 0, 10957, 19782, kDateMaxDays};
  for (size_t i = 0; i < kRows; ++i) {
    dates[i] = i < edge_dates.size() ? edge_dates[i]
                                     : (static_cast<int64_t>(i) * 521 - 20000);
    times[i] = i == 0   ? kTimeMinNanos
               : i == 1 ? kTimeMaxNanos
                        : (static_cast<int64_t>(i) * 987'654'321'123LL) %
                              (kTimeMaxNanos + 1);
  }
  const uint64_t nulls[2] = {1ULL << 9U, 1ULL << 2U};

  LambScalar prog;
  prog.code.push_back({Kind::kInput, 0, 0, {}, VT::kDate});
  prog.code.push_back({Kind::kInput, 1, 0, {}, VT::kTime});
  const std::array<SF, 11> date_parts = {
      SF::kExtractYear,    SF::kExtractMonth,     SF::kExtractDay,
      SF::kExtractQuarter, SF::kExtractDayofyear, SF::kExtractDayofweek,
      SF::kExtractWeekday, SF::kExtractWeek,      SF::kExtractIsoyear,
      SF::kExtractIsoweek, SF::kUnixDate,
  };
  const std::array<SF, 6> time_parts = {
      SF::kExtractHour,        SF::kExtractMinute,      SF::kExtractSecond,
      SF::kExtractMillisecond, SF::kExtractMicrosecond, SF::kExtractNanosecond,
  };
  for (SF part : date_parts) {
    prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
    prog.code.push_back(
        {Kind::kCallBuiltin, 0, 0, {}, VT::kInt64, {}, part, 1});
  }
  for (SF part : time_parts) {
    prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
    prog.code.push_back(
        {Kind::kCallBuiltin, 1, 0, {}, VT::kInt64, {}, part, 1});
  }
  prog.outputs.push_back(static_cast<uint32_t>(prog.code.size()));
  prog.code.push_back(
      {Kind::kCallBuiltin, 12, 0, {}, VT::kDate, {}, SF::kDateFromUnixDate, 1});
  prog.SyncSlotCounts();
  ASSERT_TRUE(prog.Valid());

  const LambScalar::Input ins[] = {{dates.data(), nulls},
                                   {times.data(), nulls}};
  const FrameRaw pf[] = {{ins, nullptr}};
  const LambScalar* ps[] = {&prog};

  const auto r = RunAndCompareJit(ps, nullptr, pf, {}, nullptr, kRows);

  ASSERT_EQ(r.count, kRows);
  for (size_t row = 0; row < kRows; ++row) {
    if (!GetBit(nulls, row)) {
      EXPECT_EQ(r.values[10][row], dates[row]);
      EXPECT_EQ(r.values[17][row], dates[row]);
    }
  }
}

TEST(TierC0Test, K6KeyBoundaryMaskContiguousIndexedAndAllWidths) {
  auto ref_mask = [](const uint8_t* keys, const uint32_t* order, size_t n,
                     size_t stride, size_t cmp_width) {
    std::vector<uint8_t> out(n, 0xAA);
    if (n == 0) return out;
    out[0] = 1U;
    for (size_t i = 1; i < n; ++i) {
      if (cmp_width == 0) {
        out[i] = 0U;
        continue;
      }
      const size_t ia = order ? order[i - 1] : i - 1;
      const size_t ib = order ? order[i] : i;
      out[i] =
          std::memcmp(keys + ia * stride, keys + ib * stride, cmp_width) != 0
              ? 1U
              : 0U;
    }
    return out;
  };
  ComputeIndexedKeyBoundaryMask(nullptr, nullptr, 0, 8, 8, nullptr);
  std::vector<uint8_t> zmask(5, 0xFF);
  ComputeIndexedKeyBoundaryMask(nullptr, nullptr, zmask.size(), 8, 0,
                                zmask.data());
  EXPECT_EQ(zmask, (std::vector<uint8_t>{1, 0, 0, 0, 0}));

  const std::array<size_t, 14> widths = {1,  4,  7,  8,  9,  15, 16,
                                         17, 24, 31, 32, 33, 64, 73};
  const std::array<size_t, 8> counts = {1, 2, 3, 4, 5, 6, 7, 19};
  for (size_t w : widths) {
    for (size_t n : counts) {
      // Shift by +1 byte to exercise unaligned AVX2/NEON loads under UBSan.
      std::vector<uint8_t> backing(1U + n * w, 0x33);
      uint8_t* keys = backing.data() + 1U;
      for (size_t i = 0; i < n; ++i) {
        const uint8_t grp = static_cast<uint8_t>((i / 2U) ^ (i == 5 ? 1U : 0U));
        std::memset(keys + i * w, grp, w);
        if (i > 0 && (i % 3U == 0U)) {
          // Flip only the last byte to catch partial-width bugs.
          keys[i * w + (w - 1U)] ^= 0x01U;
        }
      }
      std::vector<uint8_t> got(n, 0xEE);
      ComputeIndexedKeyBoundaryMask(keys, nullptr, n, w, w, got.data());
      const std::vector<uint8_t> want = ref_mask(keys, nullptr, n, w, w);
      EXPECT_EQ(got, want) << "width=" << w << " n=" << n;
    }
  }

  // Indexed prefix vs full-key masks matching SortKeyLayout.
  const std::array<JitSortKeySpec, 2> specs{{
      {.kind = JitSortKeyKind::kInt64, .ascending = true, .nullable = false},
      {.kind = JitSortKeyKind::kInt64, .ascending = true, .nullable = false},
  }};
  const SortKeyLayout layout = SortKeyLayout::Build(specs);
  ASSERT_TRUE(layout.Valid());
  ASSERT_EQ(layout.key_width, 16U);
  const std::array<int64_t, 6> p_vals = {1, 2, 1, 2, 1, 2};
  const std::array<int64_t, 6> o_vals = {10, 20, 10, 20, 30, 20};
  const void* cvals[2] = {p_vals.data(), o_vals.data()};
  const uint64_t* cnulls[2] = {nullptr, nullptr};
  std::vector<uint8_t> enc(6 * layout.key_width, 0);
  ASSERT_TRUE(EncodeSortKeysColumnsTierC0(specs, {.col_vals = cvals,
                                                  .col_nulls = cnulls,
                                                  .count = 6,
                                                  .out_keys = enc.data()}));
  const std::array<uint32_t, 6> order = {0, 2, 4, 1, 3, 5};
  std::vector<uint8_t> part_mask(6, 0xEE);
  std::vector<uint8_t> peer_mask(6, 0xEE);

  ComputeIndexedKeyBoundaryMask(enc.data(), order.data(), 6, layout.key_width,
                                layout.offsets[1], part_mask.data());
  ComputeIndexedKeyBoundaryMask(enc.data(), order.data(), 6, layout.key_width,
                                layout.key_width, peer_mask.data());

  EXPECT_EQ(part_mask, (std::vector<uint8_t>{1, 0, 0, 1, 0, 0}));
  EXPECT_EQ(peer_mask, (std::vector<uint8_t>{1, 0, 1, 1, 0, 0}));
}

TEST(TierC0Test, DI07WideDict256OrderedBinarySearchAndStringDictLut) {
  using Kind = LambScalar::Kind;
  using BO = BinaryOperation;
  using VT = ValueType;

  constexpr uint32_t kDictSize = 128U;
  constexpr uint32_t kRows = 260U;
  TileArena in_arena;
  ASSIGN_OR_ASSERT_FAIL(int64_t*, dvals,
                        in_arena.AllocTypedPadded<int64_t>(kDictSize));
  std::vector<std::string> dstrs(kDictSize);
  ASSIGN_OR_ASSERT_FAIL(StringSlice*, dslices,
                        in_arena.AllocTypedPadded<StringSlice>(kDictSize));
  for (uint32_t i = 0; i < kDictSize; ++i) {
    dvals[i] = static_cast<int64_t>(i * 3U);
    char buf[32];
    std::snprintf(buf, sizeof(buf),
                  (i % 2U == 0U) ? "item_%03u" : "long_prefix_item_%03u", i);
    dstrs[i] = buf;
    dslices[i] = MakeSlice(dstrs[i]);
  }
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, codes,
                        in_arena.AllocTypedPadded<uint8_t>(kRows));
  for (uint32_t r = 0; r < kRows; ++r) {
    codes[r] = static_cast<uint8_t>((r * 7U) % kDictSize);
  }
  ASSIGN_OR_ASSERT_FAIL(uint64_t*, null_bm,
                        in_arena.AllocNullBitmap(kRows, true));
  null_bm[0] |= (1ULL << 11U);

  TileColumnView c_int;
  c_int.data = codes;
  c_int.null_bm = null_bm;
  c_int.phys_rows = kRows;
  c_int.null_count = 1U;
  c_int.logical_type = VT::kInt64;
  c_int.phys_type = PhysType{.kind = PhysTypeKind::kI64};
  c_int.encoding = TileEncoding::kDict;
  c_int.repr = {.alignment = kTileAlignBytes,
                .tail_padding_bytes = kTileTailPadBytes};
  c_int.meta.dict = TileDictMeta{
      .values = dvals,
      .dict_size = kDictSize,
      .code_bytes = 1U,
      .ordered = true,
      .dict_id = 301ULL,
      .gen = 1ULL,
  };

  TileColumnView c_str;
  c_str.data = codes;
  c_str.null_bm = null_bm;
  c_str.phys_rows = kRows;
  c_str.null_count = 1U;
  c_str.logical_type = VT::kVarChar;
  c_str.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
  c_str.encoding = TileEncoding::kDict;
  c_str.repr = {.alignment = kTileAlignBytes,
                .tail_padding_bytes = kTileTailPadBytes,
                .slice_zero_padded = true};
  c_str.meta.dict = TileDictMeta{
      .values = dslices,
      .dict_size = kDictSize,
      .code_bytes = 1U,
      .ordered = false,
      .dict_id = 302ULL,
      .gen = 1ULL,
  };

  // Ordered string dict (strictly ascending).
  std::vector<std::string> ostrs(kDictSize);
  ASSIGN_OR_ASSERT_FAIL(StringSlice*, oslices,
                        in_arena.AllocTypedPadded<StringSlice>(kDictSize));
  for (uint32_t i = 0; i < kDictSize; ++i) {
    char buf[16];
    std::snprintf(buf, sizeof(buf), "k%03u", i);
    ostrs[i] = buf;
    oslices[i] = MakeSlice(ostrs[i]);
  }
  TileColumnView c_ostr = c_str;
  c_ostr.meta.dict.values = oslices;
  c_ostr.meta.dict.ordered = true;
  c_ostr.meta.dict.dict_id = 303ULL;

  TileView input;
  input.SetColumns(kRows, {c_int, c_str, c_ostr});
  ASSERT_TRUE(input.Valid());

  const LambScalar p_add{
      {{Kind::kInput, 0}, {Kind::kImm, 0}, {Kind::kBinary, 0, 1, BO::kAdd}},
      {},
      {},
      {},
      {10}};
  const LambScalar p_upper{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kUpper, 1}}};
  const LambScalar* projs[] = {&p_add, &p_upper};
  const size_t s0[] = {0};
  const size_t s1[] = {1};
  const TierC0FrameBinding f_proj[] = {{s0, nullptr}, {s1, nullptr}};
  const StageProgram st_proj = StageProgram::Build(nullptr, projs);
  TileArena arena_proj;
  TierC0Result res_proj;

  ASSERT_TRUE(ExecuteStageTierC0(st_proj, nullptr, projs, input, f_proj,
                                 arena_proj, &res_proj)
                  .ok());

  const LambScalar flt_int{{{Kind::kInput, 0},
                            {Kind::kImm, 0},
                            {Kind::kBinary, 0, 1, BO::kGreaterThanEquals}},
                           {},
                           {},
                           {},
                           {180}};
  int64_t lit_k050_word = 0;
  std::memcpy(&lit_k050_word, "k050", 4);
  const LambScalar flt_str{{{Kind::kInput, 0, 0, {}, VT::kVarChar},
                            {Kind::kImm, 0, 4, {}, VT::kVarChar},
                            {Kind::kBinary, 0, 1, BO::kLessThan, VT::kInt64}},
                           {},
                           {},
                           {},
                           {lit_k050_word}};
  const size_t s2[] = {2};
  const TierC0FrameBinding f_flt_i[] = {{s0, nullptr}};
  const TierC0FrameBinding f_flt_s[] = {{s2, nullptr}};
  TileArena arena_fi;
  TierC0Result res_fi;
  TileArena arena_fs;
  TierC0Result res_fs;

  ASSERT_TRUE(ExecuteStageTierC0(StageProgram::Build(&flt_int, {}), &flt_int,
                                 {}, input, f_flt_i, arena_fi, &res_fi)
                  .ok());
  ASSERT_TRUE(ExecuteStageTierC0(StageProgram::Build(&flt_str, {}), &flt_str,
                                 {}, input, f_flt_s, arena_fs, &res_fs)
                  .ok());

  ExpectL22Tile(res_proj.tile);
  EXPECT_EQ(res_proj.tile.Col(0).encoding, TileEncoding::kDict);
  EXPECT_EQ(res_proj.tile.Col(0).meta.dict.dict_size, kDictSize);
  EXPECT_EQ(res_proj.tile.Col(1).encoding, TileEncoding::kDict);
  EXPECT_EQ(res_proj.tile.Col(1).meta.dict.dict_size, kDictSize);
  EXPECT_FALSE(res_proj.tile.Col(1).meta.dict.ordered);
  for (uint32_t r = 0; r < kRows; ++r) {
    if (r == 11U) {
      EXPECT_TRUE(res_proj.tile.IsNull(0, r));
      EXPECT_TRUE(res_proj.tile.IsNull(1, r));
    } else {
      EXPECT_EQ(res_proj.tile.ValueAt(0, r).AsInt64(), dvals[codes[r]] + 10);
      std::string upper = dstrs[codes[r]];
      for (char& ch : upper) ch = static_cast<char>(std::toupper(ch));
      EXPECT_EQ(res_proj.tile.ValueAt(1, r).value.varchar_value, upper);
    }
  }
  uint32_t exp_fi = 0U;
  uint32_t exp_fs = 0U;
  for (uint32_t r = 0; r < kRows; ++r) {
    if (r == 11U) continue;
    if (dvals[codes[r]] >= 180) ++exp_fi;
    if (ostrs[codes[r]] < "k050") ++exp_fs;
  }
  EXPECT_EQ(res_fi.selected_count, exp_fi);
  EXPECT_EQ(res_fs.selected_count, exp_fs);
}

TEST(TierC0Test, DI07OrderedDictRejectsNarrowIntAndRewindsArenaOnFallback) {
  constexpr uint32_t kRows = 8U;
  constexpr uint32_t kDictSize = 4U;
  TileArena in_arena;
  ASSIGN_OR_ASSERT_FAIL(uint8_t*, codes,
                        in_arena.AllocTypedPadded<uint8_t>(kRows));
  ASSIGN_OR_ASSERT_FAIL(int16_t*, vals16,
                        in_arena.AllocTypedPadded<int16_t>(kDictSize));
  ASSIGN_OR_ASSERT_FAIL(StringSlice*, dslices,
                        in_arena.AllocTypedPadded<StringSlice>(kDictSize));
  // Dict entries 0..2 are referenced; entry 3 is unreferenced and large enough
  // to exhaust a tight TileArena grant when string kDictLut eagerly evaluates.
  const std::string big_unused(32U * 1024U, 'z');
  const std::array<std::string, kDictSize> strs = {
      "alpha_0123456789", "beta__0123456789", "gamma_0123456789", big_unused};
  for (uint32_t i = 0; i < kDictSize; ++i) {
    vals16[i] = static_cast<int16_t>(i * 10);
    dslices[i] = MakeSlice(strs[i]);
  }
  for (uint32_t r = 0; r < kRows; ++r) {
    codes[r] = static_cast<uint8_t>(r % 3U);
  }
  TileColumnView c_i16;
  c_i16.data = codes;
  c_i16.phys_rows = kRows;
  c_i16.logical_type = VT::kInt64;
  c_i16.phys_type = PhysType{.kind = PhysTypeKind::kI16};
  c_i16.encoding = TileEncoding::kDict;
  c_i16.repr = {.alignment = kTileAlignBytes,
                .tail_padding_bytes = kTileTailPadBytes,
                .slice_zero_padded = true};
  c_i16.meta.dict = TileDictMeta{
      .values = vals16,
      .dict_size = kDictSize,
      .code_bytes = 1U,
      .ordered = true,
      .dict_id = 401ULL,
      .gen = 1ULL,
  };
  TileColumnView c_str = c_i16;
  c_str.logical_type = VT::kVarChar;
  c_str.phys_type = PhysType{.kind = PhysTypeKind::kSlice16};
  c_str.meta.dict.values = dslices;
  c_str.meta.dict.ordered = false;
  c_str.meta.dict.dict_id = 402ULL;
  TileView input;
  input.SetColumns(kRows, {c_i16, c_str});
  ASSERT_TRUE(input.Valid());

  const LambScalar flt_i16{{{Kind::kInput, 0},
                            {Kind::kImm, 0},
                            {Kind::kBinary, 0, 1, BO::kGreaterThanEquals}},
                           {},
                           {},
                           {},
                           {10}};
  const size_t s0[] = {0};
  const TierC0FrameBinding f_flt[] = {{s0, nullptr}};
  TileArena arena_flt;
  TierC0Result res_flt;
  const Status st_flt =
      ExecuteStageTierC0(StageProgram::Build(&flt_i16, {}), &flt_i16, {}, input,
                         f_flt, arena_flt, &res_flt);

  ASSERT_TRUE(st_flt.ok());
  uint32_t exp_flt = 0U;
  for (uint32_t r = 0; r < kRows; ++r) {
    if (vals16[codes[r]] >= 10) ++exp_flt;
  }
  EXPECT_EQ(res_flt.selected_count, exp_flt);

  QueryMemoryCoordinator coord(nullptr);
  ASSIGN_OR_ASSERT_FAIL(QueryMemoryGrant, tiny_grant,
                        coord.AcquireGrant(16U * 1024U));
  TileArena tight_arena(&tiny_grant);
  const LambScalar p_upper{
      {{Kind::kInput, 0, 0, {}, VT::kVarChar},
       {Kind::kCallBuiltin, 0, 0, {}, VT::kVarChar, {}, SF::kUpper, 1}}};
  const LambScalar* projs[] = {&p_upper};
  const size_t s1[] = {1};
  const TierC0FrameBinding f_proj[] = {{s1, nullptr}};
  const StageProgram st_proj = StageProgram::Build(nullptr, projs);
  TierC0Result res_proj;

  const Status st_up = ExecuteStageTierC0(st_proj, nullptr, projs, input,
                                          f_proj, tight_arena, &res_proj);

  ASSERT_TRUE(st_up.ok()) << st_up.GetMessage();
  EXPECT_EQ(res_proj.tile.Col(0).encoding, TileEncoding::kFlat);
  for (uint32_t r = 0; r < kRows; ++r) {
    std::string exp = strs[codes[r]];
    for (char& ch : exp) ch = static_cast<char>(std::toupper(ch));
    EXPECT_EQ(res_proj.tile.ValueAt(0, r).value.varchar_value, exp);
  }
}

TEST(TierC0Test, SwcScatterValidationEmptyBloomAndSkewParity) {
  constexpr uint32_t kMaxFanout = SwcScatterDesc::kMaxFanout;
  constexpr uint32_t kSlots = SwcScatterDesc::kLineSlots;
  alignas(64) std::array<uint32_t, kMaxFanout * kSlots> swc_lines{};
  std::array<uint32_t, kMaxFanout + 1U> counts{};
  std::array<uint32_t, kMaxFanout> cursors{};
  std::array<uint32_t, kMaxFanout> swc_counts{};

  SwcScatterDesc bad{};
  bad.counts = counts.data();
  bad.cursors = cursors.data();
  bad.swc_lines = swc_lines.data();
  bad.swc_counts = swc_counts.data();
  bad.fanout_bits = 0;
  EXPECT_EQ(ScatterRowIndicesTierC0(bad), 0U);
  bad.fanout_bits = 7;
  EXPECT_EQ(ScatterRowIndicesTierC0(bad), 0U);
  bad.fanout_bits = 6;
  bad.bit_offset = 59;
  EXPECT_EQ(ScatterRowIndicesTierC0(bad), 0U);
  bad.bit_offset = UINT32_MAX;
  EXPECT_EQ(ScatterRowIndicesTierC0(bad), 0U);

  counts.fill(99U);
  cursors.fill(99U);
  swc_counts.fill(99U);
  uint32_t rejected = 99U;
  SwcScatterDesc empty{};
  empty.counts = counts.data();
  empty.cursors = cursors.data();
  empty.swc_lines = swc_lines.data();
  empty.swc_counts = swc_counts.data();
  empty.out_rejected = &rejected;
  empty.fanout_bits = 3;
  empty.bit_offset = 61;

  EXPECT_EQ(ScatterRowIndicesTierC0(empty), 0U);
  EXPECT_EQ(rejected, 0U);
  for (uint32_t b = 0; b <= 8U; ++b) EXPECT_EQ(counts[b], 0U);
  for (uint32_t b = 0; b < 8U; ++b) {
    EXPECT_EQ(cursors[b], 0U);
    EXPECT_EQ(swc_counts[b], 0U);
  }

  constexpr uint32_t kN = 137U;
  std::vector<uint64_t> hashes(kN);
  std::vector<uint32_t> phys(kN);
  std::vector<uint32_t> out(kN);
  std::array<uint64_t, 8> bloom{};
  for (uint32_t i = 0; i < kN; ++i) {
    hashes[i] = HashUint64(i * 13ULL + 7ULL);
    phys[i] = 1000U + i * 3U;
    if (i % 3U == 0U) {
      const uint64_t h = hashes[i];
      bloom[(h >> 32U) & (bloom.size() - 1U)] |=
          (uint64_t{1} << (h & 63U)) | (uint64_t{1} << ((h >> 6U) & 63U)) |
          (uint64_t{1} << ((h >> 12U) & 63U));
    }
  }
  SwcScatterDesc d{};
  d.hashes = hashes.data();
  d.phys_rows = phys.data();
  d.bloom_words = bloom.data();
  d.bloom_mask = bloom.size() - 1U;
  d.counts = counts.data();
  d.cursors = cursors.data();
  d.scattered_out = out.data();
  d.swc_lines = swc_lines.data();
  d.swc_counts = swc_counts.data();
  d.out_rejected = &rejected;
  d.count = kN;
  d.fanout_bits = 4;
  d.bit_offset = 60;

  const size_t kept = ScatterRowIndicesTierC0(d);

  std::vector<std::vector<uint32_t>> expected(16);
  uint32_t exp_rej = 0;
  for (uint32_t i = 0; i < kN; ++i) {
    const uint64_t h = hashes[i];
    const uint64_t m = (uint64_t{1} << (h & 63U)) |
                       (uint64_t{1} << ((h >> 6U) & 63U)) |
                       (uint64_t{1} << ((h >> 12U) & 63U));
    if ((bloom[(h >> 32U) & 7U] & m) != m) {
      ++exp_rej;
      continue;
    }
    expected[static_cast<uint32_t>(h >> 60U) & 15U].push_back(phys[i]);
  }
  EXPECT_EQ(kept + exp_rej, kN);
  EXPECT_EQ(rejected, exp_rej);
  EXPECT_EQ(counts[0], 0U);
  for (uint32_t b = 0; b < 16U; ++b) {
    const uint32_t lo = counts[b];
    const uint32_t hi = counts[b + 1U];
    EXPECT_EQ(cursors[b], hi);
    EXPECT_EQ(swc_counts[b], 0U);
    ASSERT_EQ(hi - lo, expected[b].size());
    for (uint32_t j = 0; j < hi - lo; ++j) {
      EXPECT_EQ(out[lo + j], expected[b][j]);
    }
  }
}

TEST(TierC0Test, CastScalarToVarcharMatchesCastSemanticsAndSafeCast) {
  EXPECT_TRUE(LambScalar::CanCast(VT::kInt64, VT::kVarChar, false, false));
  EXPECT_TRUE(LambScalar::CanCast(VT::kDouble, VT::kVarChar, false, false));
  EXPECT_TRUE(LambScalar::CanCast(VT::kDate, VT::kVarChar, false, false));
  EXPECT_FALSE(LambScalar::CanCast(VT::kBytes, VT::kVarChar, false, false));
  EXPECT_FALSE(LambScalar::CanCast(VT::kInt64, VT::kVarChar, false, true));
  EXPECT_FALSE(LambScalar::CanCast(VT::kInt64, VT::kVarChar, true, false));

  const std::array<int64_t, 5> ivals = {0, -1, 12345,
                                        std::numeric_limits<int64_t>::min(),
                                        std::numeric_limits<int64_t>::max()};
  const std::array<std::string_view, 5> iwant = {
      "0", "", "12345", "-9223372036854775808", "9223372036854775807"};
  const uint64_t inull = 1ULL << 1;
  const std::array<double, 6> dvals = {
      0.0,
      -0.0,
      std::numeric_limits<double>::denorm_min(),
      std::numeric_limits<double>::quiet_NaN(),
      std::numeric_limits<double>::infinity(),
      -std::numeric_limits<double>::infinity()};
  const std::string denorm_want =
      FormatDoubleShortest(std::numeric_limits<double>::denorm_min());
  const std::array<std::string_view, 6> dwant = {"0",   "0",   denorm_want,
                                                 "nan", "inf", "-inf"};
  const uint64_t dnull = 0ULL;
  // kDateMaxDays == 11000000 ("32086-12-23"); 2932896 is "9999-12-31". All
  // tiers (Value::DateFromDays, DataChunk, Tier C0 clamp_date, and LLVM JIT)
  // clamp DATE values to [kDateMinDays, kDateMaxDays], so kDateMaxDays + 1
  // clamps to kDateMaxDays, while -719163 (year 0) stays in-range and fails
  // TryFormatDateDays (y <= 0).
  const std::array<int64_t, 6> dtvals = {
      0, -719162, 2932896, kDateMaxDays, -719163, kDateMaxDays + 1};
  const std::array<std::string_view, 4> dtwant = {"1970-01-01", "0001-01-01",
                                                  "9999-12-31", "32086-12-23"};
  const uint64_t dtnull = 0ULL;

  const LambScalar i_prog{{{Kind::kInput, 0, 0, {}, VT::kInt64},
                           {Kind::kCast, 0, 0, {}, VT::kVarChar}}};
  const LambScalar d_prog{{{Kind::kInput, 0, 0, {}, VT::kDouble},
                           {Kind::kCast, 0, 0, {}, VT::kVarChar}}};
  const LambScalar dt_strict{{{Kind::kInput, 0, 0, {}, VT::kDate},
                              {Kind::kCast, 0, 0, {}, VT::kVarChar}}};
  const LambScalar dt_safe{{{Kind::kInput, 0, 0, {}, VT::kDate},
                            {Kind::kSafeCast, 0, 0, {}, VT::kVarChar}}};
  ASSERT_TRUE(i_prog.Valid() && i_prog.NeedsArena());
  ASSERT_TRUE(d_prog.Valid() && d_prog.NeedsArena());
  ASSERT_TRUE(dt_strict.Valid() && dt_strict.NeedsArena());
  ASSERT_TRUE(dt_safe.Valid() && dt_safe.NeedsArena());

  LambStageArena arena;
  {
    const LambScalar::Input ins[] = {{ivals.data(), &inull}};
    int64_t ov[5]{};
    uint64_t on[1]{};
    const LambScalar::Output outs[] = {{ins, nullptr, ov, on}};
    const LambScalar* ps[] = {&i_prog};
    ASSERT_EQ(RunStageTierC0(ps, nullptr, outs, nullptr, 0, 5, nullptr, nullptr,
                             nullptr, &arena),
              5U);
    EXPECT_TRUE(GetBit(on, 1));
    for (size_t k : {0U, 2U, 3U, 4U}) {
      EXPECT_FALSE(GetBit(on, k));
      EXPECT_EQ(std::bit_cast<const StringSlice*>(ov[k])->View(), iwant[k]);
    }
  }
  {
    const LambScalar::Input ins[] = {{dvals.data(), &dnull}};
    int64_t ov[6]{};
    uint64_t on[1]{};
    const LambScalar::Output outs[] = {{ins, nullptr, ov, on}};
    const LambScalar* ps[] = {&d_prog};
    ASSERT_EQ(RunStageTierC0(ps, nullptr, outs, nullptr, 0, 6, nullptr, nullptr,
                             nullptr, &arena),
              6U);
    for (size_t k = 0; k < 6; ++k) {
      EXPECT_FALSE(GetBit(on, k));
      EXPECT_EQ(std::bit_cast<const StringSlice*>(ov[k])->View(), dwant[k]);
    }
  }
  {
    const LambScalar::Input ins[] = {{dtvals.data(), &dtnull}};
    int64_t ov[6]{};
    uint64_t on[1]{};
    const LambScalar::Output outs[] = {{ins, nullptr, ov, on}};
    const LambScalar* ps_strict[] = {&dt_strict};
    EXPECT_EQ(RunStageTierC0(ps_strict, nullptr, outs, nullptr, 0, 6, nullptr,
                             nullptr, nullptr, &arena),
              UINT64_MAX);
    EXPECT_TRUE(arena.GetStatus().ok());
    arena.Reset();
    const LambScalar* ps_safe[] = {&dt_safe};
    ASSERT_EQ(RunStageTierC0(ps_safe, nullptr, outs, nullptr, 0, 6, nullptr,
                             nullptr, nullptr, &arena),
              6U);
    for (size_t k = 0; k < 4; ++k) {
      EXPECT_FALSE(GetBit(on, k));
      EXPECT_EQ(std::bit_cast<const StringSlice*>(ov[k])->View(), dtwant[k]);
    }
    EXPECT_TRUE(GetBit(on, 4));
    ASSERT_FALSE(GetBit(on, 5));
    EXPECT_EQ(std::bit_cast<const StringSlice*>(ov[5])->View(), "32086-12-23");
  }
  {
    const LambScalar::Input ins[] = {{ivals.data(), nullptr}};
    int64_t ov[5]{};
    uint64_t on[1]{};
    const LambScalar::Output outs[] = {{ins, nullptr, ov, on}};
    const LambScalar* ps[] = {&i_prog};
    QueryMemoryCoordinator coord(nullptr);
    auto grant = coord.AcquireGrant(1);
    ASSERT_TRUE(grant.HasValue());
    LambStageArena tight(&grant.Value());
    EXPECT_EQ(RunStageTierC0(ps, nullptr, outs, nullptr, 0, 5, nullptr, nullptr,
                             nullptr, &tight),
              UINT64_MAX);
    EXPECT_EQ(tight.GetStatus().GetCode(), StatusCode::kMemoryLimitExceeded);
  }
}

}  // namespace
}  // namespace tinylamb
