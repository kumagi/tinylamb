/** Copyright 2026 KUMAZAKI Hiroki. Licensed under Apache-2.0. */
#include "expression/lamb_ssa.hpp"

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "common/hash.hpp"
#include "common/parallel_work.hpp"
#include "common/random_string.hpp"
#include "common/runtime_filter.hpp"
#include "common/test_util.hpp"
#include "expression/exact_sum.hpp"
#include "expression/in_expression.hpp"
#include "expression/lamb_ssa_codegen.hpp"
#include "expression/phys_type.hpp"

namespace tinylamb {
namespace {

struct SsaIrDumpCapture {
  std::filesystem::path dir;
  ScopedEnvVar dump_env;
  ScopedEnvVar opt_env;
  ScopedEnvVar tier_env;

  static std::filesystem::path MakeDir() {
    DrainBackgroundTasksForTest();
    auto p = std::filesystem::temp_directory_path() /
             ("lamb-ssa-test-" + RandomString());
    std::filesystem::create_directories(p);
    return p;
  }

  SsaIrDumpCapture()
      : dir(MakeDir()),
        dump_env("TINYLAMB_JIT_DUMP_DIR", dir.string().c_str()),
        opt_env("TINYLAMB_JIT_DISABLE_OPT", "0"),
        tier_env("TINYLAMB_JIT_TIER", nullptr) {}

  ~SsaIrDumpCapture() {
    DrainBackgroundTasksForTest();
    std::error_code ignored;
    std::filesystem::remove_all(dir, ignored);
  }

  [[nodiscard]] std::string ReadSingleLl(std::string_view tag_prefix) const {
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
      const auto name = entry.path().filename().string();
      if (!name.starts_with(tag_prefix) || !name.ends_with(".ll") ||
          name.ends_with(".pre.ll")) {
        continue;
      }
      std::ifstream ifs(entry.path());
      std::ostringstream oss;
      oss << ifs.rdbuf();
      return oss.str();
    }
    return {};
  }
};

// L29 group-prefetch lowering runs only on caller-supplied L8a scratch: adds a
// trailing scratch pointer param (before the loop is built) and attaches it.
struct GpScratch {
  SsaValueId ptr{kInvalidSsaValue};
  uint8_t alias{0U};
};

GpScratch AddGpScratchParam(LambSsaBuilder& b) {
  const uint8_t a = b.AddAliasDomain("gp_scr", /*readonly=*/false);
  return {b.AddParam(SsaParam{
              .name = "gp_scr", .type = SsaType::Ptr(a), .noalias = true}),
          a};
}

void AttachGpScratch(LambSsaBuilder& b, SsaRegionId loop_r, GpScratch scr,
                     uint32_t cap = 2048U) {
  auto& reg = b.Program().regions[loop_r];
  reg.amac_scratch_base = scr.ptr;
  reg.amac_scratch_capacity = cap;
  reg.amac_scratch_alias = scr.alias;
}

TEST(LambSsaTest, VerifierRejectsMalformedPrograms) {
  LambSsaProgram empty;
  EXPECT_FALSE(VerifyLambSsa(empty).ok());

  LambSsaBuilder b("bad_alias", SsaType::Void());
  (void)b.AddParam(SsaParam{.name = "p", .type = SsaType::Ptr(/*alias=*/7)});
  b.Return();
  EXPECT_FALSE(VerifyLambSsa(b.Program()).ok());

  LambSsaBuilder bad_tile("bad_tile", SsaType::Void());
  const SsaValueId z = bad_tile.ConstI64(0);
  const SsaValueId n = bad_tile.ConstI64(100);
  auto lh = bad_tile.BeginLoop(SsaRegionKind::kLoopTile, "t", z, n, {}, 1,
                               /*tile_rows=*/10);
  bad_tile.EndLoop(lh, {});
  bad_tile.Return();
  EXPECT_FALSE(VerifyLambSsa(bad_tile.Program()).ok());

  LambSsaBuilder bad_amac("bad_amac", SsaType::Void());
  const SsaValueId az = bad_amac.ConstI64(0);
  const SsaValueId an = bad_amac.ConstI64(16);
  auto ah =
      bad_amac.BeginAmac("am", az, an, /*ring_size=*/1, /*num_stages=*/1, {});
  bad_amac.EndAmac(ah, {});
  bad_amac.Return();
  EXPECT_FALSE(VerifyLambSsa(bad_amac.Program()).ok());
}

TEST(LambSsaTest, LatticeFoldGvnDceLicmAndErrorSink) {
  LambSsaBuilder b("opt_passes", SsaType::I64());
  const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
  const SsaValueId p_in = b.AddParam(SsaParam{.name = "in",
                                              .type = SsaType::Ptr(a_in),
                                              .noalias = true,
                                              .readonly = true});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId c10 = b.ConstI64(10);
  const SsaValueId c20 = b.ConstI64(20);
  const SsaValueId safe_sum = b.Add(c10, c20, SsaCheckMode::kCheckedOvf);

  auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, "scan", zero, p_n,
                        std::array{zero}, /*lanes=*/1);
  const SsaValueId inv_a = b.Add(safe_sum, b.ConstI64(5));
  const SsaValueId inv_b = b.Add(b.ConstI64(5), safe_sum);
  const SsaValueId dead = b.Mul(inv_a, b.ConstI64(7));
  (void)dead;
  const SsaValueId v = b.LoadAt(p_in, lh.iv, SsaType::I64());
  const SsaValueId scaled = b.Mul(v, b.ConstI64(8));
  const SsaValueId scaled2 = b.Mul(b.ConstI64(16), v);
  const SsaValueId err_flag = b.ConstBool(false);
  (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
               std::array{err_flag, b.ConstI64(-1)}, 0,
               static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
  const SsaValueId acc1 = b.Add(lh.carried[0], b.Add(scaled, scaled2));
  const SsaValueId acc2 = b.Add(acc1, b.Add(inv_a, inv_b));
  const auto outs = b.EndLoop(lh, std::array{acc2});
  b.Return(outs[0]);

  LambSsaProgram prog = std::move(b).Finish();
  ASSERT_TRUE(VerifyLambSsa(prog).ok());

  const auto st = OptimizeLambSsa(prog);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().ovf_checks_elided, 1U);
  EXPECT_GE(st.Value().constants_folded, 1U);
  EXPECT_GE(st.Value().strength_reduced, 2U);
  EXPECT_GE(st.Value().gvn_eliminated, 1U);
  EXPECT_GE(st.Value().dce_eliminated, 1U);
  EXPECT_GE(st.Value().hoisted_licm, 1U);
  EXPECT_EQ(st.Value().error_barriers_sunk, 1U);
  EXPECT_FALSE(ExplainLambSsa(prog).empty());
}

TEST(LambSsaTest, MicroBufferDecoupledFusionPassAndExecution) {
  LambSsaBuilder b("mbuf_probe_sum", SsaType::I64(), "tl_mbuf");
  const uint8_t a_keys = b.AddAliasDomain("keys", /*readonly=*/true);
  const uint8_t a_tbl = b.AddAliasDomain("tbl", /*readonly=*/true);
  const SsaValueId p_keys = b.AddParam(SsaParam{.name = "keys",
                                                .type = SsaType::Ptr(a_keys),
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_tbl = b.AddParam(SsaParam{.name = "tbl",
                                               .type = SsaType::Ptr(a_tbl),
                                               .noalias = true,
                                               .readonly = true});
  const SsaValueId p_mask =
      b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});

  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId c_tile = b.ConstI64(256);
  auto tile = b.BeginLoop(SsaRegionKind::kLoopTile, "tile", zero, p_n,
                          std::array{zero}, /*lanes=*/1, /*tile_rows=*/256);
  const SsaValueId tend_raw = b.Add(tile.iv, c_tile, SsaCheckMode::kNuw);
  const SsaValueId tend =
      b.Select(b.ICmp(SsaCmpPred::kULt, tend_raw, p_n), tend_raw, p_n);

  auto inner = b.BeginLoop(SsaRegionKind::kLoopVec, "probe", tile.iv, tend,
                           std::array{tile.carried[0]}, /*lanes=*/1);
  const SsaValueId key = b.LoadAt(p_keys, inner.iv, SsaType::I64());
  const SsaValueId h = b.HashInt64(key);
  const SsaValueId slot = b.And(h, p_mask);
  const SsaValueId slot_ptr = b.Gep(p_tbl, slot, 8);
  b.Prefetch(slot_ptr, /*for_write=*/false, /*locality=*/1);
  const SsaValueId val = b.Load(slot_ptr, SsaType::I64());
  const SsaValueId next_sum = b.Add(inner.carried[0], val);
  const auto inner_out = b.EndLoop(inner, std::array{next_sum});
  const auto tile_out = b.EndLoop(tile, std::array{inner_out[0]});
  b.Return(tile_out[0]);

  LambSsaProgram prog = std::move(b).Finish();
  LambSsaOptOptions opts;
  opts.target_vec_lanes_64 = 4;

  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().micro_buffers_inserted, 1U);
  EXPECT_TRUE(prog.is_explicit_simd);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  SsaIrDumpCapture dump;
  auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                  "mbuf_probe", opts);
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("mbuf_probe_sum"));
  ASSERT_NE(fn, nullptr);

  constexpr int64_t kMask = 1023;
  std::vector<int64_t> tbl(kMask + 1);
  for (int64_t i = 0; i <= kMask; ++i) tbl[i] = i * 17 - 5;

  for (const int64_t n :
       {0LL, 1LL, 3LL, 7LL, 64LL, 255LL, 256LL, 257LL, 1031LL}) {
    std::vector<int64_t> keys(static_cast<size_t>(n));
    int64_t expected = 0;
    for (int64_t i = 0; i < n; ++i) {
      keys[static_cast<size_t>(i)] = (i * 1315423911LL) ^ 0x55AA55AA55AA55AALL;
      const uint64_t h_ref =
          HashUint64(static_cast<uint64_t>(keys[static_cast<size_t>(i)]));
      expected +=
          tbl[static_cast<size_t>(h_ref & static_cast<uint64_t>(kMask))];
    }
    EXPECT_EQ(fn(keys.data(), tbl.data(), kMask, n), expected) << "n=" << n;
  }

  const std::string ll = dump.ReadSingleLl("mbuf_probe");
  ASSERT_FALSE(ll.empty());
  EXPECT_NE(ll.find("<4 x i64>"), std::string::npos);
  EXPECT_NE(ll.find("!alias.scope"), std::string::npos);
  EXPECT_NE(ll.find("!noalias"), std::string::npos);
}

TEST(LambSsaTest, AmacStateMachineInterleavedLookupParity) {
  LambSsaBuilder b("amac_lookup_sum", SsaType::I64(), "tl_amac");
  const uint8_t a_keys = b.AddAliasDomain("keys", /*readonly=*/true);
  const uint8_t a_tbl = b.AddAliasDomain("tbl", /*readonly=*/true);
  const uint8_t a_ring_slot = b.AddAliasDomain("ring_slot", /*readonly=*/false);
  const SsaValueId p_keys = b.AddParam(SsaParam{.name = "keys",
                                                .type = SsaType::Ptr(a_keys),
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_tbl = b.AddParam(SsaParam{.name = "tbl",
                                               .type = SsaType::Ptr(a_tbl),
                                               .noalias = true,
                                               .readonly = true});
  const SsaValueId p_mask =
      b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});

  const SsaValueId ring = b.AllocaScratch(SsaType::I64(), 8, a_ring_slot);
  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId ring_mask = b.ConstI64(7);

  auto am = b.BeginAmac("probe2", zero, p_n, /*ring_size=*/8, /*num_stages=*/2,
                        std::array{zero});
  b.SetRegion(am.stages[0]);
  {
    const SsaValueId row = am.stage_ivs[0];
    const SsaValueId key = b.LoadAt(p_keys, row, SsaType::I64());
    const SsaValueId h = b.HashInt64(key);
    const SsaValueId slot = b.And(h, p_mask);
    const SsaValueId rpos = b.And(row, ring_mask);
    b.StoreAt(ring, rpos, slot);
    b.Prefetch(b.Gep(p_tbl, slot, 8), /*for_write=*/false, /*locality=*/1);
    b.Yield({});
  }
  b.SetRegion(am.stages[1]);
  {
    const SsaValueId row = am.stage_ivs[1];
    const SsaValueId rpos = b.And(row, ring_mask);
    const SsaValueId slot = b.LoadAt(ring, rpos, SsaType::I64());
    const SsaValueId val = b.LoadAt(p_tbl, slot, SsaType::I64());
    const SsaValueId next_sum = b.Add(am.carried[0], val);
    b.Yield(std::array{next_sum});
  }
  const auto out = b.EndAmac(am, std::array{am.carried[0]});
  b.Return(out[0]);

  LambSsaProgram prog = std::move(b).Finish();
  ASSERT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  SsaIrDumpCapture dump;
  auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                  "amac_lookup");
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("amac_lookup_sum"));
  ASSERT_NE(fn, nullptr);

  constexpr int64_t kMask = 4095;
  std::vector<int64_t> tbl(kMask + 1);
  for (int64_t i = 0; i <= kMask; ++i) tbl[i] = (i * 31) ^ 0x1234;

  for (const int64_t n : {0LL, 1LL, 3LL, 7LL, 8LL, 9LL, 16LL, 17LL, 1025LL}) {
    std::vector<int64_t> keys(static_cast<size_t>(n));
    int64_t expected = 0;
    for (int64_t i = 0; i < n; ++i) {
      keys[static_cast<size_t>(i)] = i * 97 - 12345;
      const uint64_t h_ref =
          HashUint64(static_cast<uint64_t>(keys[static_cast<size_t>(i)]));
      expected +=
          tbl[static_cast<size_t>(h_ref & static_cast<uint64_t>(kMask))];
    }
    EXPECT_EQ(fn(keys.data(), tbl.data(), kMask, n), expected) << "n=" << n;
  }

  const std::string ll = dump.ReadSingleLl("amac_lookup");
  ASSERT_FALSE(ll.empty());
  EXPECT_NE(ll.find("llvm.prefetch"), std::string::npos);
}

TEST(LambSsaTest, BitcodeRuntimeInliningSliceEq) {
  if (!LambSsaJitEnabled() || !LambSsaHasRuntimeBitcode()) {
    GTEST_SKIP() << "LLVM JIT or runtime bitcode disabled on this toolchain";
  }

  LambSsaBuilder b("bc_slice_filter", SsaType::I64(), "tl_bc");
  const uint8_t a_lhs = b.AddAliasDomain("lhs", /*readonly=*/true);
  const uint8_t a_rhs = b.AddAliasDomain("rhs", /*readonly=*/true);
  const uint8_t a_out = b.AddAliasDomain("out", /*readonly=*/false);
  const SsaValueId p_lhs = b.AddParam(SsaParam{.name = "lhs",
                                               .type = SsaType::Ptr(a_lhs),
                                               .noalias = true,
                                               .readonly = true});
  const SsaValueId p_rhs = b.AddParam(SsaParam{.name = "rhs",
                                               .type = SsaType::Ptr(a_rhs),
                                               .noalias = true,
                                               .readonly = true});
  const SsaValueId p_out = b.AddParam(SsaParam{.name = "out",
                                               .type = SsaType::Ptr(a_out),
                                               .noalias = true,
                                               .writeonly = true});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});

  const uint32_t spec_eq = b.AddCallSpec(SsaExternalCallSpec{
      .name = "TinylambBcSliceEq",
      .fallback_name = "",
      .ret_type = SsaType::U64(),
      .arg_types = {SsaType::Ptr(), SsaType::Ptr()},
      .is_bc = true,
      .readonly = true,
      .readonly_args = {},
      .nonnull_args = {},
  });

  const SsaValueId zero = b.ConstI64(0);
  auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, "eq", zero, p_n,
                        std::array{zero}, /*lanes=*/1);
  const SsaValueId l_ptr = b.Gep(p_lhs, lh.iv, sizeof(StringSlice));
  const SsaValueId r_ptr = b.Gep(p_rhs, lh.iv, sizeof(StringSlice));
  const SsaValueId eq = b.CallBc(spec_eq, std::array{l_ptr, r_ptr});
  const SsaValueId is_eq = b.ICmp(SsaCmpPred::kNe, eq, zero);
  auto ih = b.BeginIf("hit", is_eq, std::array{SsaType::I64()});
  b.StoreAt(p_out, lh.carried[0], lh.iv);
  const SsaValueId next_c =
      b.Add(lh.carried[0], b.ConstI64(1), SsaCheckMode::kNuw);
  b.BeginElse(ih, std::array{next_c});
  const auto cur_after = b.EndIf(ih, std::array{lh.carried[0]});
  const auto res = b.EndLoop(lh, std::array{cur_after[0]});
  b.Return(res[0]);

  SsaIrDumpCapture dump;
  auto mod = CompileLambSsaModule(
      std::move(b).Finish(), jit_detail::JitCompileTier::kTierA, "bc_slice");
  ASSERT_TRUE(mod.Valid());
  using Fn =
      int64_t (*)(const StringSlice*, const StringSlice*, int64_t*, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("bc_slice_filter"));
  ASSERT_NE(fn, nullptr);

  auto make_slice = [](const std::string& s) {
    return s.size() <= StringSlice::kInlineLimit
               ? StringSlice::MakeInline(s)
               : StringSlice::MakePointer(s.data(),
                                          static_cast<uint32_t>(s.size()));
  };
  const std::vector<std::string> left_s = {
      "alpha", "beta", "longer_string_exceeding_12_bytes_a", "same",
      "longer_string_exceeding_12_bytes_b"};
  const std::vector<std::string> right_s = {
      "alpha", "BETA", "longer_string_exceeding_12_bytes_a", "diff",
      "longer_string_exceeding_12_bytes_c"};
  std::vector<StringSlice> lhs(left_s.size()), rhs(right_s.size());
  for (size_t i = 0; i < left_s.size(); ++i) {
    lhs[i] = make_slice(left_s[i]);
    rhs[i] = make_slice(right_s[i]);
  }
  std::vector<int64_t> matched(left_s.size(), -1);

  const int64_t cnt = fn(lhs.data(), rhs.data(), matched.data(),
                         static_cast<int64_t>(lhs.size()));

  ASSERT_EQ(cnt, 2);
  EXPECT_EQ(matched[0], 0);
  EXPECT_EQ(matched[1], 2);

  const std::string ll = dump.ReadSingleLl("bc_slice");
  ASSERT_FALSE(ll.empty());
  EXPECT_EQ(ll.find("call i64 @TinylambBcSliceEq"), std::string::npos)
      << "Expected TinylambBcSliceEq to be fully inlined:\n"
      << ll;
}

TEST(LambSsaTest, ExplicitSimdCompressStoreParity) {
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  LambSsaBuilder b("simd_filter_i64", SsaType::I64(), "tl_simd");
  const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t a_out = b.AddAliasDomain("out", /*readonly=*/false);
  const SsaValueId p_in = b.AddParam(SsaParam{.name = "in",
                                              .type = SsaType::Ptr(a_in),
                                              .noalias = true,
                                              .readonly = true});
  const SsaValueId p_out = b.AddParam(SsaParam{.name = "out",
                                               .type = SsaType::Ptr(a_out),
                                               .noalias = true,
                                               .writeonly = true});
  const SsaValueId p_thr =
      b.AddParam(SsaParam{.name = "thr", .type = SsaType::I64()});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});

  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId vec_n = b.And(p_n, b.ConstI64(~3LL));
  const SsaValueId thr4 = b.Splat(p_thr, 4);
  auto vl = b.BeginLoop(SsaRegionKind::kLoopVec, "v4", zero, vec_n,
                        std::array{zero}, /*lanes=*/4, /*tile_rows=*/0,
                        /*trip_hint=*/256);
  const SsaValueId v = b.LoadAt(p_in, vl.iv, SsaType::I64(4));
  const SsaValueId mask = b.ICmp(SsaCmpPred::kSGt, v, thr4);
  const SsaValueId next_cur = b.CompressStore(p_out, vl.carried[0], v, mask);
  const auto v_out = b.EndLoop(vl, std::array{next_cur});
  b.Return(v_out[0]);

  SsaIrDumpCapture dump;
  auto mod = CompileLambSsaModule(
      std::move(b).Finish(), jit_detail::JitCompileTier::kTierA, "simd_filt");
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(const int64_t*, int64_t*, int64_t, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("simd_filter_i64"));
  ASSERT_NE(fn, nullptr);

  std::vector<int64_t> in(64);
  std::vector<int64_t> expected;
  for (int64_t i = 0; i < 64; ++i) {
    in[static_cast<size_t>(i)] = (i * 13) % 29 - 10;
    if (in[static_cast<size_t>(i)] > 5) {
      expected.push_back(in[static_cast<size_t>(i)]);
    }
  }
  std::vector<int64_t> out(64, 0);

  const int64_t cnt = fn(in.data(), out.data(), 5, 64);

  ASSERT_EQ(cnt, static_cast<int64_t>(expected.size()));
  out.resize(static_cast<size_t>(cnt));
  EXPECT_EQ(out, expected);

  const std::string ll = dump.ReadSingleLl("simd_filt");
  ASSERT_FALSE(ll.empty());
  EXPECT_NE(ll.find("<4 x i64>"), std::string::npos);
  EXPECT_NE(ll.find("llvm.loop.estimated_trip_count"), std::string::npos);
}

TEST(LambSsaTest, InternalHelperConstTableAndReturn2) {
  LambSsaBuilder b("pair_lookup", SsaType::I64(), "pair_lookup");
  const uint32_t tbl_idx =
      b.AddConstTable("scale_tbl", std::vector<uint32_t>{3U, 7U, 11U, 19U});

  LambSsaBuilder hb("scale_pair", SsaType::I64(), "scale_pair");
  hb.Program().return_type2 = SsaType::I64();
  hb.Program().is_internal = true;
  hb.Program().no_inline = true;
  hb.Program().preserve_most = true;
  const SsaValueId h_idx =
      hb.AddParam(SsaParam{.name = "idx", .type = SsaType::I64()});
  const SsaValueId h_val =
      hb.AddParam(SsaParam{.name = "val", .type = SsaType::I64()});
  const SsaValueId tp = hb.ConstTablePtr(tbl_idx);
  const SsaValueId factor =
      hb.ZExt(hb.LoadAt(tp, h_idx, SsaType::U32(), 4), SsaType::I64());
  hb.Return2(hb.Mul(h_val, factor), hb.Add(h_val, factor));
  const uint32_t h_fn = b.AddHelper(std::move(hb).Finish());

  const SsaValueId p_idx =
      b.AddParam(SsaParam{.name = "idx", .type = SsaType::I64()});
  const SsaValueId p_val =
      b.AddParam(SsaParam{.name = "val", .type = SsaType::I64()});
  const SsaValueId r0 = b.CallInternal(h_fn, std::array{p_idx, p_val});
  const SsaValueId r1 = b.RegionResult(r0, 1, SsaType::I64());
  b.Return(b.Add(r0, r1));

  LambSsaProgram prog = std::move(b).Finish();
  ASSERT_TRUE(VerifyLambSsa(prog).ok());
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  auto mod = CompileLambSsaModule(
      std::move(prog), jit_detail::JitCompileTier::kTierA, "pair_tbl");
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(int64_t, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("pair_lookup"));
  ASSERT_NE(fn, nullptr);

  EXPECT_EQ(fn(0, 10), 30 + 13);
  EXPECT_EQ(fn(2, 5), 55 + 16);
  EXPECT_EQ(fn(3, 4), 76 + 23);
}

TEST(LambSsaTest, LatticeFoldPow2InNestedRegionsSurvivesInstReallocation) {
  LambSsaBuilder b("nested_pow2", SsaType::I64(), "nested_pow2");
  const SsaValueId p_flag =
      b.AddParam(SsaParam{.name = "flag", .type = SsaType::I64()});
  const SsaValueId p_x =
      b.AddParam(SsaParam{.name = "x", .type = SsaType::I64()});
  const SsaValueId cond = b.ICmp(SsaCmpPred::kNe, p_flag, b.ConstI64(0));

  auto iff = b.BeginIf("branch", cond, std::array{SsaType::I64()});
  SsaValueId acc = p_x;
  // Emit enough pow2 multiplications inside the nested region to guarantee
  // multiple `prog.insts` reallocations while the parent kRegion frame holds
  // its loop index.
  for (int i = 0; i < 64; ++i) {
    acc = b.Add(acc, b.Mul(p_x, b.ConstI64(2)));
  }
  b.BeginElse(iff, std::array{acc});
  SsaValueId else_acc = p_x;
  for (int i = 0; i < 32; ++i) {
    else_acc = b.Add(else_acc, b.Mul(b.ConstI64(4), p_x));
  }
  const auto res = b.EndIf(iff, std::array{else_acc});
  b.Return(res[0]);

  LambSsaProgram prog = std::move(b).Finish();
  prog.insts.shrink_to_fit();
  const auto st = OptimizeLambSsa(prog);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().strength_reduced, 96U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  auto mod = CompileLambSsaModule(std::move(prog),
                                  jit_detail::JitCompileTier::kTierA, "npow2");
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(int64_t, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("nested_pow2"));
  ASSERT_NE(fn, nullptr);
  EXPECT_EQ(fn(1, 3), 3 + 64 * 6);
  EXPECT_EQ(fn(0, 3), 3 + 32 * 12);
}

TEST(LambSsaTest, MicroBufferWithMultipleSplattedInvariants) {
  LambSsaBuilder b("mbuf_splat", SsaType::Void(), "mbuf_splat");
  const uint8_t d_in = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t d_out = b.AddAliasDomain("out", /*readonly=*/false);
  const SsaValueId p_in =
      b.AddParam(SsaParam{.name = "in", .type = SsaType::Ptr(d_in)});
  const SsaValueId p_out =
      b.AddParam(SsaParam{.name = "out", .type = SsaType::Ptr(d_out)});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId p_k1 =
      b.AddParam(SsaParam{.name = "k1", .type = SsaType::I64()});
  const SsaValueId p_k2 =
      b.AddParam(SsaParam{.name = "k2", .type = SsaType::I64()});

  const SsaValueId zero = b.ConstI64(0);
  auto tile = b.BeginLoop(SsaRegionKind::kLoopTile, "tile", zero, p_n, {}, 1,
                          /*tile_rows=*/256);
  const SsaValueId tend_raw =
      b.Add(tile.iv, b.ConstI64(256), SsaCheckMode::kNuw);
  const SsaValueId tend =
      b.Select(b.ICmp(SsaCmpPred::kULt, tend_raw, p_n), tend_raw, p_n);
  auto inner = b.BeginLoop(SsaRegionKind::kLoopVec, "inner", tile.iv, tend, {},
                           /*lanes=*/1);
  const SsaValueId v = b.LoadAt(p_in, inner.iv, SsaType::I64());
  // Combine two loop-invariant scalars in one prefix instruction so
  // `RunMicroBufferPass` emits multiple `kSplat` ops while iterating
  // `old_ops`.
  const SsaValueId mixed = b.Xor(b.Add(v, p_k1), p_k2);
  const SsaValueId h = b.HashCombine64(b.HashInt64(mixed), p_k1);
  b.StoreAt(p_out, inner.iv, h);
  b.EndLoop(inner, {});
  b.EndLoop(tile, {});
  b.Return();

  LambSsaProgram prog = std::move(b).Finish();
  prog.operand_pool.shrink_to_fit();
  LambSsaOptOptions opts;
  opts.target_vec_lanes_64 = 4;
  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().micro_buffers_inserted, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  auto mod = CompileLambSsaModule(std::move(prog),
                                  jit_detail::JitCompileTier::kTierA, "mbsp");
  ASSERT_TRUE(mod.Valid());
  using Fn = void (*)(const int64_t*, int64_t*, int64_t, int64_t, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("mbuf_splat"));
  ASSERT_NE(fn, nullptr);
  std::vector<int64_t> in(300), out(300, 0);
  for (int64_t i = 0; i < 300; ++i) in[static_cast<size_t>(i)] = i * 7 - 50;
  fn(in.data(), out.data(), 300, 17, 41);
  EXPECT_NE(out[0], out[1]);
  EXPECT_NE(out[299], 0);
}

TEST(LambSsaTest, E22ConstCmpFoldPreservesNaNMinusZeroAndSignedness) {
  LambSsaBuilder b("e22_const_cmp", SsaType::I64(), "e22_cmp");
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double pos_zero = 0.0;
  const double neg_zero = -0.0;

  // Signed vs unsigned comparison of -1 vs 1.
  const SsaValueId m1 = b.ConstI(SsaType::I8(), -1);
  const SsaValueId p1 = b.ConstI(SsaType::I8(), 1);
  const SsaValueId slt = b.ICmp(SsaCmpPred::kSLt, m1, p1);  // true
  const SsaValueId ult = b.ICmp(SsaCmpPred::kULt, m1, p1);  // false (255 < 1)

  // Strict IEEE-754 float comparisons: NaN and -0.0 == +0.0.
  const SsaValueId c_nan = b.ConstF64(nan);
  const SsaValueId c_one = b.ConstF64(1.0);
  const SsaValueId c_pz = b.ConstF64(pos_zero);
  const SsaValueId c_nz = b.ConstF64(neg_zero);
  const SsaValueId nan_eq = b.FCmp(SsaCmpPred::kOEq, c_nan, c_nan);  // false
  const SsaValueId nan_un = b.FCmp(SsaCmpPred::kUNe, c_nan, c_one);  // true
  const SsaValueId nan_on = b.FCmp(SsaCmpPred::kONe, c_nan, c_one);  // false
  const SsaValueId z_eq = b.FCmp(SsaCmpPred::kOEq, c_nz, c_pz);      // true
  const SsaValueId z_lt = b.FCmp(SsaCmpPred::kOLt, c_nz, c_pz);      // false

  const SsaValueId c_zero = b.ConstI64(0);
  auto add_bit = [&](SsaValueId acc, SsaValueId bit, int shift) {
    return b.Or(acc, b.Shl(b.ZExt(bit, SsaType::I64()), b.ConstI64(shift)));
  };
  SsaValueId mask = c_zero;
  mask = add_bit(mask, slt, 0);
  mask = add_bit(mask, ult, 1);
  mask = add_bit(mask, nan_eq, 2);
  mask = add_bit(mask, nan_un, 3);
  mask = add_bit(mask, nan_on, 4);
  mask = add_bit(mask, z_eq, 5);
  mask = add_bit(mask, z_lt, 6);
  b.Return(mask);

  LambSsaProgram prog = std::move(b).Finish();
  const auto st = OptimizeLambSsa(prog);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().const_cmp_folded, 7U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  auto check_const_bool = [&](SsaValueId id, bool expected) {
    ASSERT_EQ(prog.insts[id].op, SsaOp::kConstInt);
    EXPECT_EQ(prog.insts[id].imm, expected ? 1 : 0);
  };
  check_const_bool(slt, true);
  check_const_bool(ult, false);
  check_const_bool(nan_eq, false);
  check_const_bool(nan_un, true);
  check_const_bool(nan_on, false);
  check_const_bool(z_eq, true);
  check_const_bool(z_lt, false);
}

TEST(LambSsaTest, E22DeadIfFlatteningAndEmptyLoopRemoval) {
  LambSsaBuilder b("e22_dead_regions", SsaType::I64(), "e22_dead");
  const uint8_t a_out = b.AddAliasDomain("out", /*readonly=*/false);
  const SsaValueId p_out =
      b.AddParam(SsaParam{.name = "out", .type = SsaType::Ptr(a_out)});
  const SsaValueId p_flag =
      b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
  const SsaValueId zero = b.ConstI64(0);

  // Constant-true kIf should flatten to its then branch.
  auto true_if = b.BeginIf("always_t", b.ICmp(SsaCmpPred::kEq, zero, zero),
                           std::array{SsaType::I64()});
  b.BeginElse(true_if, std::array{b.ConstI64(42)});
  const auto flat_res = b.EndIf(true_if, std::array{b.ConstI64(99)});

  // Side-effecting non-constant kIf must be preserved.
  auto live_if = b.BeginIf("live_store", p_flag);
  b.StoreAt(p_out, zero, flat_res[0]);
  b.EndIf(live_if);

  // Proven 0-trip loop with side effect must be removed.
  auto zero_trip = b.BeginLoop(SsaRegionKind::kLoopVec, "zt", b.ConstI64(5),
                               b.ConstI64(5), std::array{flat_res[0]}, 1);
  b.StoreAt(p_out, zero_trip.iv, b.ConstI64(7));
  const auto zt_out = b.EndLoop(zero_trip, std::array{b.ConstI64(123)});

  // Non-empty loop with an error barrier must be preserved.
  auto err_lp = b.BeginLoop(SsaRegionKind::kLoopVec, "err_keep", zero,
                            b.ConstI64(4), std::array{zt_out[0]}, 1);
  (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
               std::array{p_flag, b.ConstI64(-1)}, 0,
               static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
  const auto err_out = b.EndLoop(err_lp, std::array{err_lp.carried[0]});

  // Effect-free counted loop with unused result must be removed.
  auto dead_lp = b.BeginLoop(SsaRegionKind::kLoopVec, "dead_pure", zero,
                             b.ConstI64(8), std::array{zero}, 1);
  const auto dead_next = b.Add(dead_lp.carried[0], dead_lp.iv);
  (void)b.EndLoop(dead_lp, std::array{dead_next});

  b.Return(err_out[0]);

  LambSsaProgram prog = std::move(b).Finish();
  const auto st = OptimizeLambSsa(prog);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().dead_regions_removed, 3U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  bool saw_live_if = false;
  bool saw_err_loop = false;
  for (const SsaInstId id : prog.regions[prog.entry_region].insts) {
    if (prog.insts[id].op != SsaOp::kRegion) continue;
    const auto& r = prog.regions[prog.insts[id].sub_region];
    if (r.tag == "live_store") saw_live_if = true;
    if (r.tag == "err_keep") saw_err_loop = true;
    EXPECT_NE(r.tag, "always_t");
    EXPECT_NE(r.tag, "zt");
    EXPECT_NE(r.tag, "dead_pure");
  }
  EXPECT_TRUE(saw_live_if);
  EXPECT_TRUE(saw_err_loop);
}

TEST(LambSsaTest, E22LoopUnswitchBoundsAndParity) {
  auto make_prog = [](bool add_padding, bool invariant_cond) {
    LambSsaBuilder b("e22_unsw", SsaType::I64(), "e22_unsw");
    const SsaValueId p_flag =
        b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId zero = b.ConstI64(0);
    const SsaValueId one = b.ConstI64(1);

    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "lp", zero, p_n,
                          std::array{zero}, 1);
    const SsaValueId cond =
        invariant_cond ? p_flag
                       : b.ICmp(SsaCmpPred::kEq, b.And(lp.iv, one), zero);
    SsaValueId acc = lp.carried[0];
    if (add_padding) {
      for (int k = 0; k < 56; ++k) {
        acc = b.Xor(acc, b.Add(lp.iv, b.ConstI64(k + 1)));
      }
    }
    auto iff = b.BeginIf("sel_mode", cond, std::array{SsaType::I64()});
    const SsaValueId t_val = b.Add(acc, b.ConstI64(10));
    b.BeginElse(iff, std::array{t_val});
    const SsaValueId f_val = b.Add(acc, b.ConstI64(1));
    const auto br_out = b.EndIf(iff, std::array{f_val});
    const auto lp_out = b.EndLoop(lp, std::array{br_out[0]});
    b.Return(lp_out[0]);
    return std::move(b).Finish();
  };

  // Invariant small loop unswitches and preserves execution semantics.
  LambSsaProgram unsw = make_prog(/*add_padding=*/false,
                                  /*invariant_cond=*/true);
  const auto st_unsw = OptimizeLambSsa(unsw);
  ASSERT_TRUE(st_unsw.HasValue()) << st_unsw.GetStatus().GetMessage();
  EXPECT_EQ(st_unsw.Value().loop_unswitch, 1U);
  EXPECT_TRUE(VerifyLambSsa(unsw).ok());

  // Non-invariant condition must NOT be unswitched.
  LambSsaProgram non_inv = make_prog(/*add_padding=*/false,
                                     /*invariant_cond=*/false);
  const auto st_non_inv = OptimizeLambSsa(non_inv);
  ASSERT_TRUE(st_non_inv.HasValue()) << st_non_inv.GetStatus().GetMessage();
  EXPECT_EQ(st_non_inv.Value().loop_unswitch, 0U);

  // Oversized loop body must NOT be unswitched.
  LambSsaProgram big = make_prog(/*add_padding=*/true,
                                 /*invariant_cond=*/true);
  const auto st_big = OptimizeLambSsa(big);
  ASSERT_TRUE(st_big.HasValue()) << st_big.GetStatus().GetMessage();
  EXPECT_EQ(st_big.Value().loop_unswitch, 0U);

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  auto mod = CompileLambSsaModule(unsw, jit_detail::JitCompileTier::kTierA,
                                  "e22_unsw_mod");
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(bool, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("e22_unsw"));
  ASSERT_NE(fn, nullptr);
  EXPECT_EQ(fn(true, 0), 0);
  EXPECT_EQ(fn(false, 0), 0);
  EXPECT_EQ(fn(true, 7), 70);
  EXPECT_EQ(fn(false, 7), 7);
}

TEST(LambSsaTest, E22NestedLoopUnswitchAndO1Rauw) {
  LambSsaBuilder b("e22_nested", SsaType::I64(), "e22_nested");
  const SsaValueId p_flag =
      b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId c64 = b.ConstI64(64);

  auto tile = b.BeginLoop(SsaRegionKind::kLoopTile, "outer", zero, p_n,
                          std::array{zero}, 1, /*tile_rows=*/64);
  const SsaValueId tend_raw = b.Add(tile.iv, c64, SsaCheckMode::kNuw);
  const SsaValueId tend =
      b.Select(b.ICmp(SsaCmpPred::kULt, tend_raw, p_n), tend_raw, p_n);
  auto inner = b.BeginLoop(SsaRegionKind::kLoopVec, "inner", tile.iv, tend,
                           std::array{tile.carried[0]}, 1);
  auto iff = b.BeginIf("nested_inv", p_flag, std::array{SsaType::I64()});
  b.BeginElse(iff, std::array{b.Add(inner.carried[0], b.ConstI64(3))});
  const auto br_out =
      b.EndIf(iff, std::array{b.Add(inner.carried[0], b.ConstI64(1))});
  const auto in_out = b.EndLoop(inner, std::array{br_out[0]});
  const auto out = b.EndLoop(tile, std::array{in_out[0]});
  b.Return(out[0]);

  LambSsaProgram prog = std::move(b).Finish();
  const auto st = OptimizeLambSsa(prog);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().loop_unswitch, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                  "e22_nested_mod");
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(bool, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("e22_nested"));
  ASSERT_NE(fn, nullptr);
  EXPECT_EQ(fn(true, 130), 390);
  EXPECT_EQ(fn(false, 130), 130);
}

TEST(LambSsaTest, M13LicmContractHoistsOnlySafeNonVolatileReadonlyLoads) {
  LambSsaBuilder b("m13_licm", SsaType::I64(), "m13_licm");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const uint8_t a_ro = b.AddAliasDomain("ro", /*readonly=*/true);
  const uint8_t a_rw = b.AddAliasDomain("rw", /*readonly=*/false);
  const SsaValueId p_desc = b.AddParam(SsaParam{.name = "desc",
                                                .type = SsaType::Ptr(a_desc),
                                                .deref_bytes = 16,
                                                .nonnull = true,
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_ro = b.AddParam(SsaParam{.name = "ro",
                                              .type = SsaType::Ptr(a_ro),
                                              .deref_bytes = 8,
                                              .nonnull = true,
                                              .noalias = true,
                                              .readonly = true});
  const SsaValueId p_unbounded = b.AddParam(SsaParam{.name = "unbounded",
                                                     .type = SsaType::Ptr(a_ro),
                                                     .deref_bytes = 0,
                                                     .nonnull = false,
                                                     .noalias = true,
                                                     .readonly = true});
  const SsaValueId p_rw = b.AddParam(SsaParam{.name = "rw",
                                              .type = SsaType::Ptr(a_rw),
                                              .deref_bytes = 16,
                                              .nonnull = true,
                                              .noalias = true});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId p_flag =
      b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
  const SsaValueId zero = b.ConstI64(0);

  auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "hot", zero, p_n,
                        std::array{zero}, 1);
  // Safe to hoist: proven deref_bytes, readonly, non-volatile, unconditional.
  const SsaValueId d_safe =
      b.DescLoad(p_desc, 8, SsaType::I64(), /*is_volatile=*/false);
  const SsaValueId r_safe =
      b.LoadAt(p_ro, zero, SsaType::I64(), 8, /*is_volatile=*/false);
  // Must NOT hoist: volatile.
  const SsaValueId d_vol =
      b.DescLoad(p_desc, 0, SsaType::I64(), /*is_volatile=*/true);
  // Must NOT hoist: mutable alias domain.
  const SsaValueId rw_ld =
      b.LoadAt(p_rw, zero, SsaType::I64(), 8, /*is_volatile=*/false);
  // Must NOT hoist: deref_bytes == 0 on possibly 0-trip dynamic loop.
  const SsaValueId unb_ld =
      b.LoadAt(p_unbounded, zero, SsaType::I64(), 8, /*is_volatile=*/false);
  // Must NOT hoist: guarded inside kIf.
  auto guard_if = b.BeginIf("guarded", p_flag, std::array{SsaType::I64()});
  const SsaValueId g_ld =
      b.DescLoad(p_desc, 8, SsaType::I64(), /*is_volatile=*/false);
  b.BeginElse(guard_if, std::array{g_ld});
  const auto g_out = b.EndIf(guard_if, std::array{zero});

  const SsaValueId sum =
      b.Add(b.Add(d_safe, r_safe),
            b.Add(b.Add(d_vol, rw_ld), b.Add(unb_ld, g_out[0])));
  const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], sum)});
  b.Return(out[0]);

  LambSsaProgram prog = std::move(b).Finish();
  LambSsaOptOptions opts;
  opts.enable_gvn_dce = false;  // Keep identical guarded load for assertion.
  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().m13_licm_hoisted, 2U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  auto contains_inst = [&](SsaRegionId rid, SsaValueId target) {
    return std::ranges::find(prog.regions[rid].insts, target) !=
           prog.regions[rid].insts.end();
  };
  EXPECT_TRUE(contains_inst(prog.entry_region, d_safe));
  EXPECT_TRUE(contains_inst(prog.entry_region, r_safe));
  EXPECT_TRUE(contains_inst(lp.region, d_vol));
  EXPECT_TRUE(contains_inst(lp.region, rw_ld));
  EXPECT_TRUE(contains_inst(lp.region, unb_ld));
  EXPECT_TRUE(contains_inst(guard_if.then_reg, g_ld));
}

TEST(LambSsaTest, M13InvariantLoadLoopRolesColdAttrsAndExactParity) {
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  LambSsaBuilder b("m13_ir_attrs", SsaType::F64(), "m13_attrs");
  const uint8_t a_ro = b.AddAliasDomain("ro", /*readonly=*/true,
                                        /*exact_call_group=*/false,
                                        /*immutable_lifetime=*/true);
  const uint8_t a_ro_batch = b.AddAliasDomain("ro_batch", /*readonly=*/true);
  const uint8_t a_rw = b.AddAliasDomain("rw", /*readonly=*/false);
  const SsaValueId p_ro = b.AddParam(SsaParam{.name = "ro",
                                              .type = SsaType::Ptr(a_ro),
                                              .deref_bytes = 32,
                                              .nonnull = true,
                                              .noalias = true,
                                              .readonly = true});
  const SsaValueId p_ro_batch =
      b.AddParam(SsaParam{.name = "ro_batch",
                          .type = SsaType::Ptr(a_ro_batch),
                          .deref_bytes = 32,
                          .nonnull = true,
                          .noalias = true,
                          .readonly = true});
  const SsaValueId p_rw = b.AddParam(SsaParam{.name = "rw",
                                              .type = SsaType::Ptr(a_rw),
                                              .deref_bytes = 32,
                                              .nonnull = true,
                                              .noalias = true});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId p_cold_flag =
      b.AddParam(SsaParam{.name = "cf", .type = SsaType::Bool(1)});
  const uint32_t cold_spec = b.AddCallSpec(SsaExternalCallSpec{
      .name = "TinylambExactAddWindow3",
      .fallback_name = "",
      .ret_type = SsaType::I64(),
      .arg_types = {SsaType::Ptr(a_rw), SsaType::I32(), SsaType::I64(),
                    SsaType::I64(), SsaType::I64(), SsaType::I32()},
      .is_bc = false,
      .preserve_most = true,
      .readonly = false,
      .no_sync_no_free = false,
  });

  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId fzero = b.ConstF64(-0.0);

  // Guarded cold call should receive cold + noinline + unlikely !prof weights.
  auto cold_if = b.BeginIf("cold_miss", p_cold_flag);
  (void)b.CallCold(cold_spec, std::array{p_rw, b.ConstI32(0), zero, zero, zero,
                                         b.ConstI32(0)});
  b.EndIf(cold_if);

  // Tiny constant-trip loop (4 iterations): should unroll cleanly.
  auto tiny_lp = b.BeginLoop(SsaRegionKind::kLoopVec, "tiny", zero,
                             b.ConstI64(4), std::array{fzero}, 1, 0, 0,
                             /*nuw_step=*/true, /*disable_vec_unroll=*/true);
  const SsaValueId tv = b.LoadAt(p_ro, tiny_lp.iv, SsaType::F64(), 8);
  const auto tiny_out =
      b.EndLoop(tiny_lp, std::array{b.FAdd(tiny_lp.carried[0], tv)});

  // Small reduction loop: must NOT be blanketed with unroll.disable or
  // fast-math flags.
  auto red_lp = b.BeginLoop(SsaRegionKind::kLoopVec, "red", zero, p_n,
                            std::array{tiny_out[0]}, 1, 0, 0,
                            /*nuw_step=*/true, /*disable_vec_unroll=*/true);
  const SsaValueId rv = b.LoadAt(p_ro_batch, red_lp.iv, SsaType::F64(), 8);
  const SsaValueId mv = b.LoadAt(p_rw, red_lp.iv, SsaType::F64(), 8);
  const auto red_out =
      b.EndLoop(red_lp, std::array{b.FAdd(red_lp.carried[0], b.FAdd(rv, mv))});
  b.Return(red_out[0]);

  SsaIrDumpCapture dump;
  auto mod =
      CompileLambSsaModule(std::move(b).Finish(),
                           jit_detail::JitCompileTier::kTierA, "m13_attrs_mod");
  ASSERT_TRUE(mod.Valid());

  const std::string pre_ll = [&]() {
    for (const auto& entry : std::filesystem::directory_iterator(dump.dir)) {
      const auto name = entry.path().filename().string();
      if (name.starts_with("m13_attrs_mod") && name.ends_with(".pre.ll")) {
        std::ifstream ifs(entry.path());
        std::ostringstream oss;
        oss << ifs.rdbuf();
        return oss.str();
      }
    }
    return std::string{};
  }();
  ASSERT_FALSE(pre_ll.empty());
  size_t inv_count = 0;
  for (size_t pos = 0;
       (pos = pre_ll.find("!invariant.load", pos)) != std::string::npos;
       pos += 15) {
    ++inv_count;
  }
  // Only the lifetime-immutable `p_ro` load (not `p_ro_batch` or `p_rw`) may
  // carry `!invariant.load`.
  EXPECT_EQ(inv_count, 1U) << pre_ll;
  EXPECT_NE(pre_ll.find("llvm.loop.unroll.full"), std::string::npos);
  EXPECT_NE(pre_ll.find("llvm.loop.unroll.count"), std::string::npos);
  EXPECT_NE(pre_ll.find("cold"), std::string::npos);
  EXPECT_NE(pre_ll.find("noinline"), std::string::npos);
  EXPECT_NE(pre_ll.find("!prof"), std::string::npos);

  const std::string post_ll = dump.ReadSingleLl("m13_attrs_mod");
  ASSERT_FALSE(post_ll.empty());
  EXPECT_EQ(post_ll.find("fast "), std::string::npos);
  EXPECT_EQ(post_ll.find("reassoc "), std::string::npos);
  EXPECT_EQ(post_ll.find("contract "), std::string::npos);
  EXPECT_EQ(post_ll.find("nsz "), std::string::npos);

  // Verify bit-exact execution (including -0.0 and NaN propagation).
  using Fn = double (*)(const double*, const double*, double*, int64_t, bool);
  auto fn = reinterpret_cast<Fn>(mod.Address("m13_ir_attrs"));
  ASSERT_NE(fn, nullptr);
  const std::array<double, 4> ro_vals = {1.0, 2.0, -0.0, 4.0};
  std::array<double, 4> rw_vals = {10.0, 20.0, 30.0, 40.0};
  EXPECT_DOUBLE_EQ(fn(ro_vals.data(), ro_vals.data(), rw_vals.data(), 4, false),
                   114.0);
  rw_vals[2] = std::numeric_limits<double>::quiet_NaN();
  EXPECT_TRUE(
      std::isnan(fn(ro_vals.data(), ro_vals.data(), rw_vals.data(), 4, false)));
}

TEST(LambSsaTest, JitStatsRecordsPerKernelLambSsaCounters) {
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  LambSsaBuilder b("stats_kernel", SsaType::I64(), "stats_k");
  const uint8_t a_desc = b.AddAliasDomain("desc", /*readonly=*/true);
  const SsaValueId p_desc = b.AddParam(SsaParam{.name = "desc",
                                                .type = SsaType::Ptr(a_desc),
                                                .deref_bytes = 16,
                                                .nonnull = true,
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_flag =
      b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId zero = b.ConstI64(0);
  auto dead_if = b.BeginIf("const_t", b.ICmp(SsaCmpPred::kEq, zero, zero),
                           std::array{SsaType::I64()});
  b.BeginElse(dead_if, std::array{b.ConstI64(1)});
  const auto di_out = b.EndIf(dead_if, std::array{b.ConstI64(2)});
  auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "lp", zero, p_n,
                        std::array{di_out[0]}, 1);
  const SsaValueId d = b.DescLoad(p_desc, 0, SsaType::I64());
  auto iff = b.BeginIf("inv", p_flag, std::array{SsaType::I64()});
  b.BeginElse(iff, std::array{b.Add(lp.carried[0], d)});
  const auto br = b.EndIf(iff, std::array{lp.carried[0]});
  const auto out = b.EndLoop(lp, std::array{br[0]});
  b.Return(out[0]);

  SsaIrDumpCapture dump;
  auto mod = CompileLambSsaModule(std::move(b).Finish(),
                                  jit_detail::JitCompileTier::kTierA,
                                  "stats_kernel_tag");
  ASSERT_TRUE(mod.Valid());
  jit_detail::FlushJitStatsForTest();

  std::string stats_json;
  for (const auto& entry : std::filesystem::directory_iterator(dump.dir)) {
    const auto name = entry.path().filename().string();
    if (name.starts_with("jit_stats-") && name.ends_with(".json")) {
      std::ifstream ifs(entry.path());
      std::ostringstream oss;
      oss << ifs.rdbuf();
      stats_json = oss.str();
      break;
    }
  }
  ASSERT_FALSE(stats_json.empty());
  EXPECT_NE(stats_json.find("\"tier\":\"A\""), std::string::npos);
  EXPECT_NE(stats_json.find("\"lamb_ssa\":{"), std::string::npos);
  EXPECT_NE(stats_json.find("\"amac_loops_lowered\":0"), std::string::npos);
  EXPECT_NE(stats_json.find("\"micro_buffers_inserted\":0"), std::string::npos);
  EXPECT_NE(stats_json.find("\"double_range_proven\":0"), std::string::npos);
  EXPECT_NE(stats_json.find("\"loop_unswitch\":1"), std::string::npos);
  EXPECT_NE(stats_json.find("\"dead_regions_removed\":2"), std::string::npos);
  EXPECT_NE(stats_json.find("\"sparse_touched_soa\":0"), std::string::npos);
  EXPECT_NE(stats_json.find("\"monomorphic_probe_spec\":0"), std::string::npos);
  EXPECT_NE(stats_json.find("\"m13_licm_hoisted\":1"), std::string::npos);
}

TEST(LambSsaTest, M13LicmDoesNotHoistLoadPastNestedBreakIfOrDiv) {
  LambSsaBuilder b("m13_no_spec_break", SsaType::I64(), "m13_nb");
  const uint8_t a_ro = b.AddAliasDomain("ro", /*readonly=*/true);
  const SsaValueId p_ro = b.AddParam(SsaParam{.name = "ro",
                                              .type = SsaType::Ptr(a_ro),
                                              .deref_bytes = 0,
                                              .nonnull = false,
                                              .noalias = true,
                                              .readonly = true});
  const SsaValueId p_d =
      b.AddParam(SsaParam{.name = "d", .type = SsaType::I64()});
  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId four = b.ConstI64(4);

  auto lp1 = b.BeginLoop(SsaRegionKind::kLoopVec, "brk_guard", zero, four,
                         std::array{zero}, 1);
  auto null_if = b.BeginIf("null_chk", b.IsNullPtr(p_ro));
  b.BreakIf(b.ConstBool(true), std::array{lp1.carried[0]});
  b.EndIf(null_if);
  const SsaValueId ld1 = b.LoadAt(p_ro, zero, SsaType::I64(), 8);
  const auto out1 = b.EndLoop(lp1, std::array{b.Add(lp1.carried[0], ld1)});

  auto lp2 = b.BeginLoop(SsaRegionKind::kLoopVec, "div_guard", zero, four,
                         std::array{out1[0]}, 1);
  const SsaValueId q = b.SDiv(four, p_d);
  const SsaValueId ld2 = b.LoadAt(p_ro, zero, SsaType::I64(), 8);
  const auto out2 =
      b.EndLoop(lp2, std::array{b.Add(lp2.carried[0], b.Add(q, ld2))});
  b.Return(out2[0]);

  LambSsaProgram prog = std::move(b).Finish();
  LambSsaOptOptions opts;
  opts.enable_gvn_dce = false;
  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().m13_licm_hoisted, 0U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  auto contains_inst = [&](SsaRegionId rid, SsaValueId target) {
    return std::ranges::find(prog.regions[rid].insts, target) !=
           prog.regions[rid].insts.end();
  };
  EXPECT_TRUE(contains_inst(lp1.region, ld1));
  EXPECT_TRUE(contains_inst(lp2.region, ld2));
}

TEST(LambSsaTest, E22FlattenedIfInsideUnswitchedLoopAndBreakIfPreserved) {
  // 1) A constant `kIf` flattened inside a loop before the same loop is
  //    unswitched must remap through `subst.Resolve` before `vmap` lookup.
  LambSsaBuilder b("e22_flat_then_unsw", SsaType::I64(), "e22_ftu");
  const SsaValueId p_flag =
      b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId zero = b.ConstI64(0);

  auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "lp", zero, p_n,
                        std::array{zero}, 1);
  auto const_if =
      b.BeginIf("always_t", b.ConstBool(true), std::array{SsaType::I64()});
  b.BeginElse(const_if, std::array{b.Add(lp.iv, b.ConstI64(1))});
  const auto flat = b.EndIf(const_if, std::array{zero});
  auto inv_if = b.BeginIf("mode", p_flag, std::array{SsaType::I64()});
  b.BeginElse(inv_if, std::array{b.Add(lp.carried[0], flat[0])});
  const auto br = b.EndIf(inv_if, std::array{lp.carried[0]});
  const auto out = b.EndLoop(lp, std::array{br[0]});
  b.Return(out[0]);

  LambSsaProgram prog = std::move(b).Finish();
  const auto st = OptimizeLambSsa(prog);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().dead_regions_removed, 1U);
  EXPECT_EQ(st.Value().loop_unswitch, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  // 2) An identity-yield loop with a nested `kBreakIf` carrying a non-identity
  //    value must NOT be deleted.
  LambSsaBuilder b2("e22_break_keep", SsaType::I64(), "e22_bk");
  const SsaValueId z2 = b2.ConstI64(0);
  auto lp2 = b2.BeginLoop(SsaRegionKind::kLoopVec, "bk_lp", z2, b2.ConstI64(10),
                          std::array{z2}, 1);
  auto hit =
      b2.BeginIf("hit3", b2.ICmp(SsaCmpPred::kEq, lp2.iv, b2.ConstI64(3)));
  b2.BreakIf(b2.ConstBool(true), std::array{b2.ConstI64(42)});
  b2.EndIf(hit);
  const auto out2 = b2.EndLoop(lp2, std::array{lp2.carried[0]});
  b2.Return(out2[0]);

  LambSsaProgram prog2 = std::move(b2).Finish();
  const auto st2 = OptimizeLambSsa(prog2);

  ASSERT_TRUE(st2.HasValue()) << st2.GetStatus().GetMessage();
  EXPECT_EQ(st2.Value().dead_regions_removed, 0U);
  EXPECT_TRUE(VerifyLambSsa(prog2).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  auto mod1 = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                   "e22_ftu_mod");
  ASSERT_TRUE(mod1.Valid());
  using Fn1 = int64_t (*)(bool, int64_t);
  auto fn1 = reinterpret_cast<Fn1>(mod1.Address("e22_flat_then_unsw"));
  ASSERT_NE(fn1, nullptr);
  EXPECT_EQ(fn1(true, 5), 15);
  EXPECT_EQ(fn1(false, 5), 0);

  auto mod2 = CompileLambSsaModule(prog2, jit_detail::JitCompileTier::kTierA,
                                   "e22_bk_mod");
  ASSERT_TRUE(mod2.Valid());
  using Fn2 = int64_t (*)();
  auto fn2 = reinterpret_cast<Fn2>(mod2.Address("e22_break_keep"));
  ASSERT_NE(fn2, nullptr);
  EXPECT_EQ(fn2(), 42);
}

TEST(LambSsaTest, E22SubstCycleSafeAndUnusedMultiResultLoopErasesRegionRes) {
  // Verify repeated `RunLatticeFoldPass` + `RunGvnDcePass` + dead multi-result
  // loop removal inside an unswitched outer loop never leaves a dangling
  // `kRegionResult` or hits a substitution cycle.
  LambSsaBuilder b("e22_multi_dead", SsaType::I64(), "e22_md");
  const SsaValueId p_flag =
      b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId one = b.ConstI64(1);

  auto outer = b.BeginLoop(SsaRegionKind::kLoopVec, "outer", zero, p_n,
                           std::array{zero}, 1);
  auto dead_multi = b.BeginLoop(SsaRegionKind::kLoopVec, "dead2", zero,
                                b.ConstI64(4), std::array{zero, one}, 1);
  (void)b.EndLoop(dead_multi, std::array{b.Add(dead_multi.carried[0], one),
                                         b.Add(dead_multi.carried[1], one)});
  auto iff = b.BeginIf("sel", p_flag, std::array{SsaType::I64()});
  b.BeginElse(iff, std::array{b.Add(outer.carried[0], one)});
  const auto br = b.EndIf(iff, std::array{outer.carried[0]});
  const auto out = b.EndLoop(outer, std::array{br[0]});
  b.Return(out[0]);

  LambSsaProgram prog = std::move(b).Finish();
  LambSsaOptOptions opts;
  opts.enable_gvn_dce = false;  // Ensure E22 itself cleans up kRegionResult.
  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().dead_regions_removed, 1U);
  EXPECT_EQ(st.Value().loop_unswitch, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());
  for (const auto& reg : prog.regions) {
    for (const SsaInstId iid : reg.insts) {
      EXPECT_NE(prog.insts[iid].op, SsaOp::kRegionResult)
          << "dangling kRegionResult survived in " << reg.tag;
    }
  }
}

TEST(LambSsaTest, L25StageAFailClosedRejections) {
  // 1) Unknown external call (mem_mode >= 5) must NOT be split/lowered.
  {
    LambSsaBuilder b("l25_rej_mem5", SsaType::I64(), "l25_rej_mem5");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const uint32_t ext = b.AddCallSpec(SsaExternalCallSpec{
        .name = "opaque_alloc",
        .fallback_name = "",
        .ret_type = SsaType::I64(),
        .arg_types = {SsaType::I64()},
        .mem_mode = 5U,
    });
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "lp", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId idx = b.CallCold(ext, std::array{k});
    const SsaValueId v = b.LoadAt(p_t, idx, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
    EXPECT_EQ(st.Value().micro_buffers_inserted, 0U);
  }

  // 2) Untagged mutable store (alias_set == 0) must fail closed.
  {
    LambSsaBuilder b("l25_rej_alias0", SsaType::I64(), "l25_rej_alias0");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_out =
        b.AddParam(SsaParam{.name = "out", .type = SsaType::Ptr(/*alias=*/0)});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "lp", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId v = b.LoadAt(p_t, k, SsaType::I64());
    b.StoreAt(p_out, lp.iv, v);
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
    EXPECT_EQ(st.Value().micro_buffers_inserted, 0U);
  }

  // 3) Outer-loop `kBreakIf`, `enable_micro_buffer=false`, and
  //    `tinylamb_scalar_stage*` (G5 alloca=0) must all leave loop untouched.
  auto make_simple_irreg = [](std::string fn_name, bool with_break) {
    LambSsaBuilder b(fn_name, SsaType::I64(), fn_name);
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "lp", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId h = b.HashInt64(k);
    const SsaValueId idx = b.And(h, b.ConstI64(15));
    const SsaValueId v = b.LoadAt(p_t, idx, SsaType::I64());
    if (with_break) {
      b.BreakIf(b.ICmp(SsaCmpPred::kEq, v, z), std::array{lp.carried[0]});
    }
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    return std::move(b).Finish();
  };

  {
    auto p_brk = make_simple_irreg("l25_rej_brk", /*with_break=*/true);
    const auto st = OptimizeLambSsa(p_brk);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
    EXPECT_EQ(st.Value().micro_buffers_inserted, 0U);
  }
  {
    auto p_dis = make_simple_irreg("l25_rej_dis", /*with_break=*/false);
    LambSsaOptOptions opts;
    opts.enable_micro_buffer = false;
    opts.target_vec_lanes_64 = 4;
    const auto st = OptimizeLambSsa(p_dis, opts);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
    EXPECT_EQ(st.Value().micro_buffers_inserted, 0U);
  }
  {
    auto p_ss = make_simple_irreg("tinylamb_scalar_stage_l25",
                                  /*with_break=*/false);
    LambSsaOptOptions opts;
    opts.target_vec_lanes_64 = 4;
    const auto st = OptimizeLambSsa(p_ss, opts);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
    EXPECT_EQ(st.Value().micro_buffers_inserted, 0U);
    for (const auto& inst : p_ss.insts) {
      EXPECT_NE(inst.op, SsaOp::kAllocaScratch);
    }
  }

  // 4) Unprovable nested `kBreakIf` inside `kLoopWhile` must fail closed.
  {
    LambSsaBuilder b("l25_rej_while_brk", SsaType::I64(), "l25_rej_wb");
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "lp", z, p_n, std::array{z}, 1);
    auto wh = b.BeginWhile("bad_ch", std::array{lp.iv});
    const SsaValueId v = b.LoadAt(p_t, wh.carried[0], SsaType::I64());
    // Two separate `kBreakIf`s cannot be inverted as a canonical collision
    // chain, so Stage A must fail closed.
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, v, z), std::array{v});
    b.BreakIf(b.ICmp(SsaCmpPred::kSLt, v, z), std::array{v});
    const auto w_out = b.EndLoop(wh, std::array{v});
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], w_out[0])});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
  }
}

TEST(LambSsaTest, L25AutoMicroBufferAndMultiStageAmacRingParity) {
  // Standalone kLoopVec with stage-0 SIMD ALU/hash + stage-1 & stage-2
  // irregular loads -> auto-tiled Stage B (.mbuf_v/.mbuf_t) + Stage C
  // (.am.go/.am.x) with skip-edge forwarding.
  LambSsaBuilder b("l25_auto_2hop", SsaType::I64(), "l25_2hop");
  const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
  const uint8_t a_t1 = b.AddAliasDomain("t1", /*readonly=*/true);
  const uint8_t a_t2 = b.AddAliasDomain("t2", /*readonly=*/true);
  const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                             .type = SsaType::Ptr(a_k),
                                             .noalias = true,
                                             .readonly = true});
  const SsaValueId p_t1 = b.AddParam(SsaParam{.name = "t1",
                                              .type = SsaType::Ptr(a_t1),
                                              .noalias = true,
                                              .readonly = true});
  const SsaValueId p_t2 = b.AddParam(SsaParam{.name = "t2",
                                              .type = SsaType::Ptr(a_t2),
                                              .noalias = true,
                                              .readonly = true});
  const SsaValueId p_mask =
      b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});

  const SsaValueId z = b.ConstI64(0);
  auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "hop2", z, p_n, std::array{z},
                        /*lanes=*/1);
  const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
  const SsaValueId s0_extra = b.Add(k, b.ConstI64(3));
  const SsaValueId h = b.HashInt64(s0_extra);
  const SsaValueId i1 = b.And(h, p_mask);
  const SsaValueId i2 = b.LoadAt(p_t1, i1, SsaType::I64());
  const SsaValueId v2 = b.LoadAt(p_t2, i2, SsaType::I64());
  // Skip-edge: `s0_extra` produced in stage 0, consumed in stage 2.
  const SsaValueId next = b.Add(lp.carried[0], b.Add(v2, s0_extra));
  const auto out = b.EndLoop(lp, std::array{next});
  b.Return(out[0]);

  LambSsaProgram prog = std::move(b).Finish();
  LambSsaOptOptions opts;
  opts.target_vec_lanes_64 = 4;
  opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().micro_buffers_inserted, 1U);
  EXPECT_GE(st.Value().amac_loops_lowered, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  SsaIrDumpCapture dump;
  auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                  "l25_2hop_mod", opts);
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(const int64_t*, const int64_t*, const int64_t*,
                         int64_t, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("l25_auto_2hop"));
  ASSERT_NE(fn, nullptr);

  constexpr int64_t kMask = 255;
  std::vector<int64_t> t1(kMask + 1), t2(kMask + 1);
  for (int64_t i = 0; i <= kMask; ++i) {
    t1[static_cast<size_t>(i)] = (i * 37 + 11) & kMask;
    t2[static_cast<size_t>(i)] = i * 19 - 7;
  }
  for (const int64_t n : {0LL, 1LL, 7LL, 8LL, 9LL, 15LL, 16LL, 17LL, 31LL, 32LL,
                          33LL, 65LL, 257LL}) {
    std::vector<int64_t> keys(static_cast<size_t>(n));
    int64_t expected = 0;
    for (int64_t i = 0; i < n; ++i) {
      keys[static_cast<size_t>(i)] = (i * 1234567LL) ^ 0xCAFE;
      const int64_t ex = keys[static_cast<size_t>(i)] + 3;
      const uint64_t h_ref = HashUint64(static_cast<uint64_t>(ex));
      const int64_t i1_ref = static_cast<int64_t>(h_ref & kMask);
      const int64_t i2_ref = t1[static_cast<size_t>(i1_ref)];
      expected += t2[static_cast<size_t>(i2_ref)] + ex;
    }
    EXPECT_EQ(fn(keys.data(), t1.data(), t2.data(), kMask, n), expected)
        << "n=" << n;
  }

  const std::string ll = dump.ReadSingleLl("l25_2hop_mod");
  ASSERT_FALSE(ll.empty());
  EXPECT_NE(ll.find(".mbuf_v"), std::string::npos);
  EXPECT_NE(ll.find(".mbuf_t"), std::string::npos);
  EXPECT_NE(ll.find(".am.go"), std::string::npos);
  EXPECT_NE(ll.find(".am.x"), std::string::npos);
  EXPECT_NE(ll.find("llvm.prefetch"), std::string::npos);
}

TEST(LambSsaTest, L25CollisionChainWhileMidRingErrorsAndPreserveOrder) {
  // Variable-length hash collision chain (`kLoopWhile`) with mixed hop lengths,
  // ordered output writes (`preserve_order = true`), and mid-ring errors where
  // row `i` fails inside S0/S2 after row `i+4` was already refilled.
  LambSsaBuilder b("l25_chain", SsaType::I64(), "l25_chain");
  b.Program().preserve_order = true;
  const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
  const uint8_t a_head = b.AddAliasDomain("head", /*readonly=*/true);
  const uint8_t a_nkey = b.AddAliasDomain("nkey", /*readonly=*/true);
  const uint8_t a_nval = b.AddAliasDomain("nval", /*readonly=*/true);
  const uint8_t a_nnext = b.AddAliasDomain("nnext", /*readonly=*/true);
  const uint8_t a_out = b.AddAliasDomain("out", /*readonly=*/false);
  const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                             .type = SsaType::Ptr(a_k),
                                             .noalias = true,
                                             .readonly = true});
  const SsaValueId p_head = b.AddParam(SsaParam{.name = "head",
                                                .type = SsaType::Ptr(a_head),
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_nkey = b.AddParam(SsaParam{.name = "nkey",
                                                .type = SsaType::Ptr(a_nkey),
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_nval = b.AddParam(SsaParam{.name = "nval",
                                                .type = SsaType::Ptr(a_nval),
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_nnext = b.AddParam(SsaParam{.name = "nnext",
                                                 .type = SsaType::Ptr(a_nnext),
                                                 .noalias = true,
                                                 .readonly = true});
  const SsaValueId p_out = b.AddParam(SsaParam{.name = "out",
                                               .type = SsaType::Ptr(a_out),
                                               .noalias = true,
                                               .writeonly = true});
  const SsaValueId p_mask =
      b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});

  const GpScratch gp_scr = AddGpScratchParam(b);
  const SsaValueId z = b.ConstI64(0);
  const SsaValueId m1 = b.ConstI64(-1);
  auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "probe_ch", z, p_n,
                        std::array{z}, 1);
  const SsaValueId key = b.LoadAt(p_k, lp.iv, SsaType::I64());
  const SsaValueId bucket = b.And(b.HashInt64(key), p_mask);
  const SsaValueId head = b.LoadAt(p_head, bucket, SsaType::I64());
  b.SetInstLocality(head, SsaMemLocality::kIrregular);

  auto wh = b.BeginWhile("ch", std::array{head});
  const SsaValueId cur = wh.carried[0];
  const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur, m1);
  const SsaValueId safe_cur = b.Select(is_end, z, cur);
  const SsaValueId ckey = b.LoadAt(p_nkey, safe_cur, SsaType::I64());
  b.SetInstLocality(ckey, SsaMemLocality::kChained);
  const SsaValueId is_hit = b.ICmp(SsaCmpPred::kEq, ckey, key);
  b.BreakIf(b.Or(is_end, is_hit), std::array{cur});
  const SsaValueId nxt = b.LoadAt(p_nnext, cur, SsaType::I64());
  const auto ch_out = b.EndLoop(wh, std::array{nxt});

  const SsaValueId found = ch_out[0];
  const SsaValueId miss = b.ICmp(SsaCmpPred::kEq, found, m1);
  const SsaValueId safe_f = b.Select(miss, z, found);
  const SsaValueId fval = b.LoadAt(p_nval, safe_f, SsaType::I64());
  const SsaValueId rval = b.Select(miss, m1, fval);
  b.StoreAt(p_out, lp.iv, rval);
  const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], rval)});
  b.Return(out[0]);
  AttachGpScratch(b, lp.region, gp_scr);

  LambSsaProgram prog = std::move(b).Finish();
  LambSsaOptOptions opts;
  opts.enable_micro_buffer = true;
  opts.enable_amac_lower = true;
  opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  SsaIrDumpCapture dump;
  auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                  "l25_chain_mod", opts);
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(const int64_t*, const int64_t*, const int64_t*,
                         const int64_t*, const int64_t*, int64_t*, int64_t,
                         int64_t, uint8_t*);
  auto fn = reinterpret_cast<Fn>(mod.Address("l25_chain"));
  ASSERT_NE(fn, nullptr);

  constexpr int64_t kMask = 15;
  std::vector<int64_t> head_tbl(kMask + 1, -1);
  std::vector<int64_t> nkey{0}, nval{0}, nnext{-1};
  auto insert_node = [&](int64_t k, int64_t v) {
    const size_t bkt = static_cast<size_t>(
        HashUint64(static_cast<uint64_t>(k)) & static_cast<uint64_t>(kMask));
    const int64_t id = static_cast<int64_t>(nkey.size());
    nkey.push_back(k);
    nval.push_back(v);
    nnext.push_back(head_tbl[bkt]);
    head_tbl[bkt] = id;
  };
  // Force collisions so chains contain 0, 1, 2, 3, and 4+ hops.
  for (int64_t k = 1; k <= 60; ++k) insert_node(k, k * 11 + 5);

  alignas(64) std::array<uint8_t, 2048> scratch{};
  for (const int64_t n : {0LL, 1LL, 7LL, 8LL, 9LL, 15LL, 16LL, 17LL, 33LL}) {
    std::vector<int64_t> probe(static_cast<size_t>(n));
    std::vector<int64_t> out_vals(static_cast<size_t>(n), -999);
    std::vector<int64_t> exp_vals(static_cast<size_t>(n), -1);
    int64_t exp_sum = 0;
    for (int64_t i = 0; i < n; ++i) {
      const int64_t k = (i % 5 == 0) ? (900 + i) : ((i * 7) % 60 + 1);
      probe[static_cast<size_t>(i)] = k;
      const size_t bkt = static_cast<size_t>(
          HashUint64(static_cast<uint64_t>(k)) & static_cast<uint64_t>(kMask));
      int64_t node = head_tbl[bkt];
      while (node != -1 && nkey[static_cast<size_t>(node)] != k) {
        node = nnext[static_cast<size_t>(node)];
      }
      const int64_t v = node == -1 ? -1 : nval[static_cast<size_t>(node)];
      exp_vals[static_cast<size_t>(i)] = v;
      exp_sum += v;
    }
    const int64_t got =
        fn(probe.data(), head_tbl.data(), nkey.data(), nval.data(),
           nnext.data(), out_vals.data(), kMask, n, scratch.data());
    EXPECT_EQ(got, exp_sum) << "n=" << n;
    EXPECT_EQ(out_vals, exp_vals) << "n=" << n;
  }

  const std::string ll = dump.ReadSingleLl("l25_chain_mod");
  ASSERT_FALSE(ll.empty());
  EXPECT_NE(ll.find(".am.go"), std::string::npos);
  EXPECT_NE(ll.find(".am.x"), std::string::npos);
  EXPECT_NE(ll.find("llvm.prefetch"), std::string::npos);
}

TEST(LambSsaTest, L25MidRingErrorOrderingAndSameGroupRmwParity) {
  // 1) Mid-ring error ordering: row `i` fails in S1 (bail = -20) while row
  //    `i+4` fails in S0 (bail = -10). Ordered retirement guarantees -20 wins.
  {
    LambSsaBuilder b("l25_mid_err", SsaType::I64(), "l25_merr");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "merr", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId bad0 = b.ICmp(SsaCmpPred::kSLt, k, z);
    (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
                 std::array{bad0, b.ConstI64(-10)}, 0,
                 static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
    const SsaValueId safe_k = b.Select(bad0, z, k);
    const SsaValueId v = b.LoadAt(p_t, safe_k, SsaType::I64());
    const SsaValueId bad1 = b.ICmp(SsaCmpPred::kSLt, v, z);
    (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
                 std::array{bad1, b.ConstI64(-20)}, 0,
                 static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions amac_opts;
    amac_opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, amac_opts);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());

    if (LambSsaJitEnabled()) {
      auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                      "l25_merr_mod", amac_opts);
      ASSERT_TRUE(mod.Valid());
      using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t);
      auto fn = reinterpret_cast<Fn>(mod.Address("l25_mid_err"));
      ASSERT_NE(fn, nullptr);
      std::vector<int64_t> tbl = {1, 2, 3, -99, 5};
      std::vector<int64_t> keys(16, 0);
      keys[2] = 3;   // Fails in S1 with -20.
      keys[6] = -1;  // Fails later (row 6 > 2) in S0 with -10.
      EXPECT_EQ(fn(keys.data(), tbl.data(), 16), -20);
      keys[1] = -1;  // Now row 1 < 2 fails in S0 with -10.
      EXPECT_EQ(fn(keys.data(), tbl.data(), 16), -10);
      keys[1] = 0;
      keys[2] = 1;
      keys[6] = 2;
      EXPECT_EQ(fn(keys.data(), tbl.data(), 16), 14 * 1 + 2 + 3);
    }
  }

  // 2) Same-group RMW collision safety: duplicate `gid` values within the same
  //    ring window must never lose an update.
  {
    LambSsaBuilder b("l25_rmw", SsaType::I64(), "l25_rmw");
    const uint8_t a_gid = b.AddAliasDomain("gid", /*readonly=*/true);
    const uint8_t a_val = b.AddAliasDomain("val", /*readonly=*/true);
    const uint8_t a_st = b.AddAliasDomain("st", /*readonly=*/false);
    const SsaValueId p_gid = b.AddParam(SsaParam{.name = "gid",
                                                 .type = SsaType::Ptr(a_gid),
                                                 .noalias = true,
                                                 .readonly = true});
    const SsaValueId p_val = b.AddParam(SsaParam{.name = "val",
                                                 .type = SsaType::Ptr(a_val),
                                                 .noalias = true,
                                                 .readonly = true});
    const SsaValueId p_st = b.AddParam(
        SsaParam{.name = "st", .type = SsaType::Ptr(a_st), .noalias = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "rmw", z, p_n, std::array{z}, 1);
    const SsaValueId g = b.LoadAt(p_gid, lp.iv, SsaType::I64());
    const SsaValueId d = b.LoadAt(p_val, lp.iv, SsaType::I64());
    const SsaValueId cur = b.LoadAt(p_st, g, SsaType::I64());
    const SsaValueId nxt = b.Add(cur, d);
    b.StoreAt(p_st, g, nxt);
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], d)});
    b.Return(out[0]);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions amac_opts;
    amac_opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, amac_opts);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());

    if (LambSsaJitEnabled()) {
      auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                      "l25_rmw_mod", amac_opts);
      ASSERT_TRUE(mod.Valid());
      using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t*, int64_t);
      auto fn = reinterpret_cast<Fn>(mod.Address("l25_rmw"));
      ASSERT_NE(fn, nullptr);
      constexpr int64_t kGroups = 4;
      std::vector<int64_t> gids(37), vals(37), state(kGroups, 0),
          expected(kGroups, 0);
      int64_t exp_sum = 0;
      for (int64_t i = 0; i < 37; ++i) {
        gids[static_cast<size_t>(i)] = i % kGroups;
        vals[static_cast<size_t>(i)] = (i * 3) + 1;
        expected[static_cast<size_t>(i % kGroups)] +=
            vals[static_cast<size_t>(i)];
        exp_sum += vals[static_cast<size_t>(i)];
      }
      EXPECT_EQ(fn(gids.data(), vals.data(), state.data(), 37), exp_sum);
      EXPECT_EQ(state, expected);
    }
  }

  // 3) `preserve_order = true` rejects an earlier-stage store.
  {
    LambSsaBuilder b("l25_rej_ord", SsaType::I64(), "l25_rej_ord");
    b.Program().preserve_order = true;
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const uint8_t a_o = b.AddAliasDomain("o", /*readonly=*/false);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_o = b.AddParam(SsaParam{.name = "o",
                                               .type = SsaType::Ptr(a_o),
                                               .noalias = true,
                                               .writeonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "ord", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    b.StoreAt(p_o, lp.iv, k);  // Stage-0 store violates preserve_order split.
    const SsaValueId v = b.LoadAt(p_t, k, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
  }
}

TEST(LambSsaTest, L25ExactF64SumBitExactAcrossAmacRing) {
  auto make_ef64 = []() {
    LambSsaBuilder b("l25_exact_f64", SsaType::I64(), "l25_ef64");
    const uint8_t a_idx = b.AddAliasDomain("idx", /*readonly=*/true);
    const uint8_t a_vals = b.AddAliasDomain("vals", /*readonly=*/true);
    const SsaValueId p_idx = b.AddParam(SsaParam{.name = "idx",
                                                 .type = SsaType::Ptr(a_idx),
                                                 .noalias = true,
                                                 .readonly = true});
    const SsaValueId p_vals = b.AddParam(SsaParam{.name = "vals",
                                                  .type = SsaType::Ptr(a_vals),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId bt = b.ConstBool(true);
    const SsaValueId bf = b.ConstBool(false);
    const std::array<SsaValueId, 6> init_st{z, z, z, bf, bf, bf};
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "ef64", z, p_n, init_st, 1);
    const SsaValueId r = b.LoadAt(p_idx, lp.iv, SsaType::I64());
    const SsaValueId bits = b.LoadAt(p_vals, r, SsaType::I64());
    b.SetInstLocality(bits, SsaMemLocality::kIrregular);
    std::array<SsaValueId, 6> st_in{lp.carried[0], lp.carried[1],
                                    lp.carried[2], lp.carried[3],
                                    lp.carried[4], lp.carried[5]};
    const auto st_out = b.ExactF64WinStep(bits, bt, z, st_in);
    const auto out = b.EndLoop(lp, st_out);
    b.Return(out[0]);
    return std::move(b).Finish();
  };

  LambSsaProgram prog = make_ef64();
  LambSsaOptOptions amac_opts;
  amac_opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  const auto st = OptimizeLambSsa(prog, amac_opts);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  SsaIrDumpCapture dump;
  auto mod_amac =
      CompileLambSsaModule(make_ef64(), jit_detail::JitCompileTier::kTierA,
                           "l25_ef64_amac", amac_opts);
  LambSsaOptOptions no_l25;
  no_l25.enable_micro_buffer = false;
  no_l25.enable_amac_lower = false;
  auto mod_tier_d = CompileLambSsaModule(
      make_ef64(), jit_detail::JitCompileTier::kTierD, "l25_ef64_d", no_l25);
  ASSERT_TRUE(mod_amac.Valid());
  ASSERT_TRUE(mod_tier_d.Valid());
  using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t);
  auto fn_a = reinterpret_cast<Fn>(mod_amac.Address("l25_exact_f64"));
  auto fn_d = reinterpret_cast<Fn>(mod_tier_d.Address("l25_exact_f64"));
  ASSERT_NE(fn_a, nullptr);
  ASSERT_NE(fn_d, nullptr);

  const std::vector<double> vals = {
      1.0e16, -0.0, 1.0, -1.0e16, std::numeric_limits<double>::denorm_min(),
      0.0};
  std::vector<int64_t> bits(vals.size());
  for (size_t i = 0; i < vals.size(); ++i) {
    bits[i] = std::bit_cast<int64_t>(vals[i]);
  }
  const std::vector<int64_t> idxs = {0, 1, 2, 3, 4, 5};
  EXPECT_EQ(fn_a(idxs.data(), bits.data(), static_cast<int64_t>(idxs.size())),
            fn_d(idxs.data(), bits.data(), static_cast<int64_t>(idxs.size())));

  const std::vector<double> special_vals = {
      std::numeric_limits<double>::infinity(),
      -std::numeric_limits<double>::infinity(),
      std::numeric_limits<double>::quiet_NaN(), -0.0};
  std::vector<int64_t> sbits(special_vals.size());
  for (size_t i = 0; i < special_vals.size(); ++i) {
    sbits[i] = std::bit_cast<int64_t>(special_vals[i]);
  }
  const std::vector<int64_t> sidxs = {0, 1, 2, 3};
  EXPECT_EQ(
      fn_a(sidxs.data(), sbits.data(), static_cast<int64_t>(sidxs.size())),
      fn_d(sidxs.data(), sbits.data(), static_cast<int64_t>(sidxs.size())));

  const std::string ll = dump.ReadSingleLl("l25_ef64_amac");
  ASSERT_FALSE(ll.empty());
  EXPECT_EQ(ll.find("fast "), std::string::npos);
  EXPECT_EQ(ll.find("reassoc "), std::string::npos);
  EXPECT_EQ(ll.find("contract "), std::string::npos);
  EXPECT_EQ(ll.find("nsz "), std::string::npos);
}

TEST(LambSsaTest, L25VerifierRegressionCases) {
  // 1) K=2 (3-stage) mid-stage deferred kErrorBarrier + cross-stage bail
  //    value computed in S0 and consumed in S2.
  {
    LambSsaBuilder b("l25_k2_err", SsaType::I64(), "l25_k2e");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t1 = b.AddAliasDomain("t1", /*readonly=*/true);
    const uint8_t a_t2 = b.AddAliasDomain("t2", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t1 = b.AddParam(SsaParam{.name = "t1",
                                                .type = SsaType::Ptr(a_t1),
                                                .noalias = true,
                                                .readonly = true});
    const SsaValueId p_t2 = b.AddParam(SsaParam{.name = "t2",
                                                .type = SsaType::Ptr(a_t2),
                                                .noalias = true,
                                                .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "k2e", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    // Computed in S0, referenced by kErrorBarrier in S2.
    const SsaValueId s0_bail = b.Sub(z, b.Add(lp.iv, b.ConstI64(100)));
    const SsaValueId i1 = b.LoadAt(p_t1, k, SsaType::I64());
    const SsaValueId bad1 = b.ICmp(SsaCmpPred::kSLt, i1, z);
    (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
                 std::array{bad1, b.ConstI64(-20)}, 0,
                 static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
    const SsaValueId safe_i1 = b.Select(bad1, z, i1);
    const SsaValueId v2 = b.LoadAt(p_t2, safe_i1, SsaType::I64());
    const SsaValueId bad2 = b.ICmp(SsaCmpPred::kSLt, v2, z);
    (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
                 std::array{bad2, s0_bail}, 0,
                 static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v2)});
    b.Return(out[0]);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions amac_opts;
    amac_opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, amac_opts);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());

    if (LambSsaJitEnabled()) {
      auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                      "l25_k2e_mod", amac_opts);
      ASSERT_TRUE(mod.Valid());
      using Fn =
          int64_t (*)(const int64_t*, const int64_t*, const int64_t*, int64_t);
      auto fn = reinterpret_cast<Fn>(mod.Address("l25_k2_err"));
      ASSERT_NE(fn, nullptr);
      std::vector<int64_t> k_in = {0, 1, 2, 0};
      std::vector<int64_t> t1 = {0, 1, -1};
      std::vector<int64_t> t2 = {5, -99};
      EXPECT_EQ(fn(k_in.data(), t1.data(), t2.data(), 4), -101);
      t2[1] = 7;
      EXPECT_EQ(fn(k_in.data(), t1.data(), t2.data(), 4), -20);
      t1[2] = 0;
      EXPECT_EQ(fn(k_in.data(), t1.data(), t2.data(), 4), 22);
    }
  }

  // 2) Unguarded post-barrier load in the same stage fails closed.
  {
    LambSsaBuilder b("l25_rej_post_bar", SsaType::I64(), "l25_rpb");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "lp", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
                 std::array{b.ICmp(SsaCmpPred::kSLt, k, z), b.ConstI64(-1)}, 0,
                 static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
    const SsaValueId s0_ld2 =
        b.LoadAt(p_k, b.Add(lp.iv, b.ConstI64(1)), SsaType::I64());
    const SsaValueId v = b.LoadAt(p_t, s0_ld2, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
  }

  // 3) mem_mode 3/4, readonly call w/ write, and alias_set==0 load w/ write
  //    must all fail closed.
  auto test_call_reject = [](uint8_t mem_mode, bool ro, bool with_store) {
    LambSsaBuilder b("l25_rej_call", SsaType::I64(), "l25_rc");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const uint8_t a_o = b.AddAliasDomain("o", /*readonly=*/false);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_o = b.AddParam(SsaParam{.name = "o",
                                               .type = SsaType::Ptr(a_o),
                                               .noalias = true,
                                               .writeonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const uint32_t sp = b.AddCallSpec(SsaExternalCallSpec{
        .name = "ext_fn",
        .fallback_name = "",
        .ret_type = SsaType::I64(),
        .arg_types = {SsaType::I64()},
        .readonly = ro,
        .mem_mode = mem_mode,
    });
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "lp", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId c = b.CallCold(sp, std::array{k});
    const SsaValueId v = b.LoadAt(p_t, c, SsaType::I64());
    if (with_store) b.StoreAt(p_o, lp.iv, v);
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U)
        << "mem_mode=" << static_cast<int>(mem_mode) << " ro=" << ro
        << " store=" << with_store;
  };
  test_call_reject(3U, false, false);
  test_call_reject(4U, false, false);
  test_call_reject(2U, true, true);

  {
    LambSsaBuilder b("l25_rej_a0ld", SsaType::I64(), "l25_a0");
    const uint8_t a_o = b.AddAliasDomain("o", /*readonly=*/false);
    const SsaValueId p_k =
        b.AddParam(SsaParam{.name = "k", .type = SsaType::Ptr(0)});
    const SsaValueId p_t =
        b.AddParam(SsaParam{.name = "t", .type = SsaType::Ptr(0)});
    const SsaValueId p_o =
        b.AddParam(SsaParam{.name = "o", .type = SsaType::Ptr(a_o)});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "lp", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId v = b.LoadAt(p_t, k, SsaType::I64());
    b.StoreAt(p_o, lp.iv, v);
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
  }

  // 4) Sequential RMW loop must NOT trigger AMAC lowering.
  {
    LambSsaBuilder b("l25_seq_rmw", SsaType::Void(), "l25_srmw");
    const uint8_t a_st = b.AddAliasDomain("st", /*readonly=*/false);
    const SsaValueId p_st =
        b.AddParam(SsaParam{.name = "st", .type = SsaType::Ptr(a_st)});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "srmw", z, p_n, {}, 1);
    const SsaValueId v = b.LoadAt(p_st, lp.iv, SsaType::I64());
    b.StoreAt(p_st, lp.iv, b.Add(v, b.ConstI64(1)));
    b.EndLoop(lp, {});
    b.Return();
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
  }

  // 5) kLoopWhile reading a written alias fails closed; kLoopWhile referencing
  //    outer IV compiles & executes cleanly.
  {
    LambSsaBuilder b("l25_rej_wh_raw", SsaType::Void(), "l25_wraw");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_rw = b.AddAliasDomain("rw", /*readonly=*/false);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_rw =
        b.AddParam(SsaParam{.name = "rw", .type = SsaType::Ptr(a_rw)});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "lp", z, p_n, {}, 1);
    const SsaValueId h = b.LoadAt(p_k, lp.iv, SsaType::I64());
    auto wh = b.BeginWhile("ch", std::array{h});
    const SsaValueId cur = b.LoadAt(p_rw, wh.carried[0], SsaType::I64());
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, cur, z), std::array{cur});
    const auto wo = b.EndLoop(wh, std::array{cur});
    b.StoreAt(p_rw, lp.iv, wo[0]);
    b.EndLoop(lp, {});
    b.Return();
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue());
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
  }

  {
    LambSsaBuilder b("l25_wh_iv", SsaType::I64(), "l25_wiv");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_nx = b.AddAliasDomain("nx", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_nx = b.AddParam(SsaParam{.name = "nx",
                                                .type = SsaType::Ptr(a_nx),
                                                .noalias = true,
                                                .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const GpScratch gp_scr = AddGpScratchParam(b);
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "wiv", z, p_n, std::array{z}, 1);
    const SsaValueId h = b.LoadAt(p_k, lp.iv, SsaType::I64());
    auto wh = b.BeginWhile("ch", std::array{h});
    const SsaValueId nx = b.LoadAt(p_nx, wh.carried[0], SsaType::I64());
    b.BreakIf(b.ICmp(SsaCmpPred::kEq, nx, z), std::array{b.Add(nx, lp.iv)});
    const auto wo = b.EndLoop(wh, std::array{nx});
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], wo[0])});
    b.Return(out[0]);
    AttachGpScratch(b, lp.region, gp_scr);
    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions amac_opts;
    amac_opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, amac_opts);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
    if (LambSsaJitEnabled()) {
      auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                      "l25_wiv_mod", amac_opts);
      ASSERT_TRUE(mod.Valid());
      using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t, uint8_t*);
      auto fn = reinterpret_cast<Fn>(mod.Address("l25_wh_iv"));
      ASSERT_NE(fn, nullptr);
      const std::vector<int64_t> starts = {1, 2, 0, 1};
      const std::vector<int64_t> nexts = {0, 2, 0};
      alignas(64) std::array<uint8_t, 2048> scratch{};
      EXPECT_EQ(fn(starts.data(), nexts.data(), 4, scratch.data()),
                0 + 1 + 2 + 3);
    }
  }

  // 6) i32 irregular index widens via SExt to i64 for kGep prefetch cleanly.
  {
    LambSsaBuilder b("l25_i32_idx", SsaType::I64(), "l25_i32");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "i32l", z, p_n, std::array{z}, 1);
    const SsaValueId idx32 = b.LoadAt(p_k, lp.iv, SsaType::I32());
    const SsaValueId v = b.LoadAt(p_t, idx32, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions amac_opts;
    amac_opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, amac_opts);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
    if (LambSsaJitEnabled()) {
      SsaIrDumpCapture dump;
      auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                      "l25_i32_mod", amac_opts);
      ASSERT_TRUE(mod.Valid());
      using Fn = int64_t (*)(const int32_t*, const int64_t*, int64_t);
      auto fn = reinterpret_cast<Fn>(mod.Address("l25_i32_idx"));
      ASSERT_NE(fn, nullptr);
      const std::vector<int32_t> k = {2, 0, 1};
      const std::vector<int64_t> t = {10, 20, 30};
      EXPECT_EQ(fn(k.data(), t.data(), 3), 60);
      const std::string ll = dump.ReadSingleLl("l25_i32_mod");
      EXPECT_NE(ll.find("llvm.prefetch"), std::string::npos);
    }
  }

  // 7) Nested kIf after a deferred kErrorBarrier (counted loop) fails closed.
  {
    LambSsaBuilder b("l25_rej_post_bar_if", SsaType::I64(),
                     "l25_rej_post_bar_if");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId one = b.ConstI64(1);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "pbif", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId bad = b.ICmp(SsaCmpPred::kSLt, k, z);
    (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
                 std::array{bad, b.ConstI64(-1)});
    auto cif = b.BeginIf("pbif.c", b.ICmp(SsaCmpPred::kEq, k, z),
                         std::array{SsaType::I64()});
    const SsaValueId v_then = b.LoadAt(p_k, b.Add(lp.iv, one), SsaType::I64());
    b.BeginElse(cif, std::array{v_then});
    const SsaValueId v_res = b.EndIf(cif, std::array{b.ConstI64(0)})[0];
    const SsaValueId v =
        b.LoadAt(p_t, b.And(b.HashInt64(v_res), b.ConstI64(7)), SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
  }

  // 8) Nested kIf in kLoopWhile s0_insts reading orig_carried fails closed.
  {
    LambSsaBuilder b("l25_rej_wh_if_car", SsaType::I64(), "l25_rej_wh_if_car");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const uint8_t a_nn = b.AddAliasDomain("nn", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_nn = b.AddParam(SsaParam{.name = "nn",
                                                .type = SsaType::Ptr(a_nn),
                                                .noalias = true,
                                                .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId m1 = b.ConstI64(-1);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "whc", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    auto cif = b.BeginIf("whc.c", b.ICmp(SsaCmpPred::kEq, lp.carried[0], z),
                         std::array{SsaType::I64()});
    b.BeginElse(cif, std::array{b.ConstI64(1)});
    const SsaValueId off = b.EndIf(cif, std::array{b.ConstI64(2)})[0];
    const SsaValueId head = b.And(b.Add(b.HashInt64(k), off), b.ConstI64(7));
    auto wh = b.BeginWhile("whc.w", std::array{head});
    const SsaValueId cur = wh.carried[0];
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur, m1);
    const SsaValueId safe_cur = b.Select(is_end, z, cur);
    const SsaValueId ckey = b.LoadAt(p_t, safe_cur, SsaType::I64());
    b.SetInstLocality(ckey, SsaMemLocality::kChained);
    const SsaValueId is_hit = b.ICmp(SsaCmpPred::kEq, ckey, k);
    b.BreakIf(b.Or(is_end, is_hit), std::array{cur});
    const SsaValueId nxt = b.LoadAt(p_nn, cur, SsaType::I64());
    const auto wout = b.EndLoop(wh, std::array{nxt});
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], wout[0])});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
  }
}

TEST(LambSsaTest, L26AdaptiveWorkingSetRegimeDispatchParity) {
  auto make_prog = [](bool with_runtime_ws) {
    LambSsaBuilder b("l26_probe_sum", SsaType::I64(), "l26_ws");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_mask =
        b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    SsaValueId p_ws = kInvalidSsaValue;
    if (with_runtime_ws) {
      p_ws = b.AddParam(SsaParam{.name = "ws_bytes", .type = SsaType::I64()});
    }
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "ws_lp", z, p_n, std::array{z}, 1);
    if (with_runtime_ws) {
      b.Program().regions[lp.region].working_set_bytes_val = p_ws;
      b.Program().regions[lp.region].l3_per_core_bytes = kDefaultL3PerCoreBytes;
    }
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId slot = b.And(b.HashInt64(k), p_mask);
    const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    return std::move(b).Finish();
  };

  // 1) Compile-time dispatch: fits in L3 -> serial (0 AMAC loops).
  LambSsaOptOptions fit_opt;
  fit_opt.target_vec_lanes_64 = 1;  // Keep serial loop untouched for assertion.
  fit_opt.working_set = SsaWorkingSetDispatch{
      .working_set_bytes = kDefaultL3PerCoreBytes / 2U,
      .l3_per_core_bytes = kDefaultL3PerCoreBytes,
  };
  LambSsaProgram prog_fit = make_prog(/*with_runtime_ws=*/false);
  const auto st_fit = OptimizeLambSsa(prog_fit, fit_opt);
  ASSERT_TRUE(st_fit.HasValue()) << st_fit.GetStatus().GetMessage();
  EXPECT_EQ(st_fit.Value().resolved_regime, SsaWorkingSetRegime::kFitsL3Serial);
  EXPECT_EQ(st_fit.Value().amac_loops_lowered, 0U);
  EXPECT_TRUE(VerifyLambSsa(prog_fit).ok());

  // 2) Compile-time dispatch: exceeds L3 -> AMAC ring lowered.
  LambSsaOptOptions big_opt;
  big_opt.target_vec_lanes_64 = 1;
  big_opt.working_set = SsaWorkingSetDispatch{
      .working_set_bytes = kDefaultL3PerCoreBytes * 4U,
      .l3_per_core_bytes = kDefaultL3PerCoreBytes,
  };
  LambSsaProgram prog_big = make_prog(/*with_runtime_ws=*/false);
  const auto st_big = OptimizeLambSsa(prog_big, big_opt);
  ASSERT_TRUE(st_big.HasValue()) << st_big.GetStatus().GetMessage();
  EXPECT_EQ(st_big.Value().resolved_regime,
            SsaWorkingSetRegime::kExceedsL3Amac);
  EXPECT_EQ(st_big.Value().amac_loops_lowered, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog_big).ok());

  // 3) Boundary compile-time values: 0 (unknown) and == L3 fail closed to
  // kFitsL3Serial; > L3 and SIZE_MAX select kExceedsL3Amac.
  EXPECT_EQ(ResolveWorkingSetRegime(SsaWorkingSetDispatch{
                .working_set_bytes = 0U,
                .l3_per_core_bytes = kDefaultL3PerCoreBytes,
            }),
            SsaWorkingSetRegime::kFitsL3Serial);
  EXPECT_EQ(ResolveWorkingSetRegime(SsaWorkingSetDispatch{
                .working_set_bytes = std::numeric_limits<size_t>::max(),
                .l3_per_core_bytes = kDefaultL3PerCoreBytes,
            }),
            SsaWorkingSetRegime::kExceedsL3Amac);
  EXPECT_EQ(ResolveWorkingSetRegime(SsaWorkingSetDispatch{
                .working_set_bytes = kDefaultL3PerCoreBytes,
                .l3_per_core_bytes = kDefaultL3PerCoreBytes,
            }),
            SsaWorkingSetRegime::kFitsL3Serial);
  EXPECT_EQ(ResolveWorkingSetRegime(SsaWorkingSetDispatch{
                .working_set_bytes = kDefaultL3PerCoreBytes + 1U,
                .l3_per_core_bytes = kDefaultL3PerCoreBytes,
            }),
            SsaWorkingSetRegime::kExceedsL3Amac);

  // 3b) Default kAuto with unknown (0) working set stays serial (0 AMAC).
  {
    LambSsaOptOptions auto_opt;
    auto_opt.target_vec_lanes_64 = 1;
    LambSsaProgram prog_auto = make_prog(/*with_runtime_ws=*/false);
    const auto st_auto = OptimizeLambSsa(prog_auto, auto_opt);
    ASSERT_TRUE(st_auto.HasValue()) << st_auto.GetStatus().GetMessage();
    EXPECT_EQ(st_auto.Value().resolved_regime,
              SsaWorkingSetRegime::kFitsL3Serial);
    EXPECT_EQ(st_auto.Value().amac_loops_lowered, 0U);
    EXPECT_TRUE(VerifyLambSsa(prog_auto).ok());
  }

  // 3c) Explicit kExceedsL3Amac lowers AMAC even when working_set_bytes == 0.
  {
    LambSsaOptOptions force_opt;
    force_opt.target_vec_lanes_64 = 1;
    force_opt.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    LambSsaProgram prog_force = make_prog(/*with_runtime_ws=*/false);
    const auto st_force = OptimizeLambSsa(prog_force, force_opt);
    ASSERT_TRUE(st_force.HasValue()) << st_force.GetStatus().GetMessage();
    EXPECT_EQ(st_force.Value().resolved_regime,
              SsaWorkingSetRegime::kExceedsL3Amac);
    EXPECT_EQ(st_force.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog_force).ok());
  }

  // 4) Runtime dispatch (Stage D of L25): emits both AMAC and serial branches.
  LambSsaOptOptions rt_opt;
  rt_opt.target_vec_lanes_64 = 1;
  LambSsaProgram prog_rt = make_prog(/*with_runtime_ws=*/true);
  const auto st_rt = OptimizeLambSsa(prog_rt, rt_opt);
  ASSERT_TRUE(st_rt.HasValue()) << st_rt.GetStatus().GetMessage();
  EXPECT_EQ(st_rt.Value().regime_dispatches_inserted, 1U);
  EXPECT_EQ(st_rt.Value().amac_loops_lowered, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog_rt).ok());

  // Verify else_region.parent aligns with the enclosing region (not then_r).
  bool checked_else_parent = false;
  for (const auto& reg : prog_rt.regions) {
    if (reg.tag == "ws_lp.l26_amac") {
      ASSERT_NE(reg.else_region, kInvalidSsaRegion);
      EXPECT_EQ(prog_rt.regions[reg.else_region].parent, reg.parent);
      checked_else_parent = true;
    }
  }
  EXPECT_TRUE(checked_else_parent);

  // 5) SsaSubstTable remaps working_set_bytes_val across GVN + DCE.
  {
    LambSsaBuilder b("l26_ws_gvn", SsaType::I64(), "l26_ws_gvn");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_mask =
        b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId p_ws =
        b.AddParam(SsaParam{.name = "ws_bytes", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId ws_dup = b.Add(p_ws, z);
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "ws_gvn", z, p_n,
                          std::array{z}, 1);
    b.Program().regions[lp.region].working_set_bytes_val = ws_dup;
    b.Program().regions[lp.region].l3_per_core_bytes = kDefaultL3PerCoreBytes;
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId slot = b.And(b.HashInt64(k), p_mask);
    const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog, rt_opt);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().regime_dispatches_inserted, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
  }

  // 6) Narrow (I16) working_set_bytes_val is rejected cleanly without
  // truncating l3_per_core_bytes.
  {
    LambSsaBuilder b("l26_ws_i16", SsaType::I64(), "l26_ws_i16");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_mask =
        b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId p_ws16 =
        b.AddParam(SsaParam{.name = "ws16", .type = SsaType::I16()});
    const SsaValueId z = b.ConstI64(0);
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "ws_i16", z, p_n,
                          std::array{z}, 1);
    b.Program().regions[lp.region].working_set_bytes_val = p_ws16;
    b.Program().regions[lp.region].l3_per_core_bytes = kDefaultL3PerCoreBytes;
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId slot = b.And(b.HashInt64(k), p_mask);
    const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);
    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog, rt_opt);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().regime_dispatches_inserted, 0U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
  }

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  SsaIrDumpCapture dump;
  auto mod_fit =
      CompileLambSsaModule(make_prog(false), jit_detail::JitCompileTier::kTierA,
                           "l26_fit_mod", fit_opt);
  auto mod_big =
      CompileLambSsaModule(make_prog(false), jit_detail::JitCompileTier::kTierA,
                           "l26_big_mod", big_opt);
  auto mod_rt =
      CompileLambSsaModule(make_prog(true), jit_detail::JitCompileTier::kTierA,
                           "l26_rt_mod", rt_opt);
  ASSERT_TRUE(mod_fit.Valid());
  ASSERT_TRUE(mod_big.Valid());
  ASSERT_TRUE(mod_rt.Valid());

  using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t, int64_t);
  using RtFn =
      int64_t (*)(const int64_t*, const int64_t*, int64_t, int64_t, int64_t);
  auto fn_fit = reinterpret_cast<Fn>(mod_fit.Address("l26_probe_sum"));
  auto fn_big = reinterpret_cast<Fn>(mod_big.Address("l26_probe_sum"));
  auto fn_rt = reinterpret_cast<RtFn>(mod_rt.Address("l26_probe_sum"));
  ASSERT_NE(fn_fit, nullptr);
  ASSERT_NE(fn_big, nullptr);
  ASSERT_NE(fn_rt, nullptr);

  constexpr int64_t kMask = 255;
  std::vector<int64_t> tbl(kMask + 1);
  for (int64_t i = 0; i <= kMask; ++i) tbl[static_cast<size_t>(i)] = i * 29 + 3;

  for (const int64_t n : {0LL, 1LL, 7LL, 16LL, 17LL, 65LL}) {
    std::vector<int64_t> keys(static_cast<size_t>(n));
    int64_t expected = 0;
    for (int64_t i = 0; i < n; ++i) {
      keys[static_cast<size_t>(i)] = i * 997 + 13;
      const uint64_t h =
          HashUint64(static_cast<uint64_t>(keys[static_cast<size_t>(i)]));
      expected += tbl[static_cast<size_t>(h & kMask)];
    }
    EXPECT_EQ(fn_fit(keys.data(), tbl.data(), kMask, n), expected) << "n=" << n;
    EXPECT_EQ(fn_big(keys.data(), tbl.data(), kMask, n), expected) << "n=" << n;
    EXPECT_EQ(fn_rt(keys.data(), tbl.data(), kMask, n, 0), expected)
        << "n=" << n;
    EXPECT_EQ(fn_rt(keys.data(), tbl.data(), kMask, n,
                    static_cast<int64_t>(kDefaultL3PerCoreBytes / 2U)),
              expected)
        << "n=" << n;
    EXPECT_EQ(fn_rt(keys.data(), tbl.data(), kMask, n,
                    static_cast<int64_t>(kDefaultL3PerCoreBytes * 4U)),
              expected)
        << "n=" << n;
    EXPECT_EQ(fn_rt(keys.data(), tbl.data(), kMask, n, -1 /*UINT64_MAX*/),
              expected)
        << "n=" << n;
  }

  const std::string ll_rt = dump.ReadSingleLl("l26_rt_mod");
  ASSERT_FALSE(ll_rt.empty());
  EXPECT_NE(ll_rt.find(".am.go"), std::string::npos);
  EXPECT_NE(ll_rt.find("llvm.prefetch"), std::string::npos);
  EXPECT_NE(ll_rt.find("ws_lp.serial"), std::string::npos);
}

TEST(LambSsaTest, L25PerFunctionScratchAndRingCap) {
  LambSsaBuilder b("l25_fn_cap", SsaType::I64(), "l25_fn_cap");
  const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
  const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
  const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                             .type = SsaType::Ptr(a_k),
                                             .noalias = true,
                                             .readonly = true});
  const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                             .type = SsaType::Ptr(a_t),
                                             .noalias = true,
                                             .readonly = true});
  const SsaValueId p_mask =
      b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  SsaValueId acc = b.ConstI64(0);
  const SsaValueId z = b.ConstI64(0);
  for (int i = 0; i < 6; ++i) {
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "cap_lp" + std::to_string(i),
                          z, p_n, std::array{acc}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId slot = b.And(b.HashInt64(k), p_mask);
    const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
    acc = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)})[0];
  }
  b.Return(acc);
  LambSsaProgram prog = std::move(b).Finish();

  LambSsaOptOptions opts;
  opts.target_vec_lanes_64 = 1;
  opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_LE(st.Value().amac_loops_lowered, 4U);
  EXPECT_GT(st.Value().amac_loops_lowered, 0U);
  size_t total_scratch = 0;
  for (const auto& inst : prog.insts) {
    if (inst.op == SsaOp::kAllocaScratch) {
      total_scratch += static_cast<size_t>(inst.aux) *
                       static_cast<size_t>(std::max<int64_t>(inst.imm, 1));
    }
  }
  EXPECT_LE(total_scratch, 2048U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  // Single wide-live-state loop exceeding the 2048-byte per-function scratch
  // cap fails closed rather than blowing stack frame size.
  LambSsaBuilder bw("l25_wide_cap", SsaType::I64(), "l25_wide_cap");
  const uint8_t aw_k = bw.AddAliasDomain("k", /*readonly=*/true);
  const uint8_t aw_t = bw.AddAliasDomain("t", /*readonly=*/true);
  const SsaValueId pw_k = bw.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(aw_k),
                                               .noalias = true,
                                               .readonly = true});
  const SsaValueId pw_t = bw.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(aw_t),
                                               .noalias = true,
                                               .readonly = true});
  const SsaValueId pw_n =
      bw.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId wz = bw.ConstI64(0);
  auto wlp = bw.BeginLoop(SsaRegionKind::kLoopVec, "wide", wz, pw_n,
                          std::array{wz}, 1);
  std::vector<SsaValueId> s0_vals;
  for (int i = 0; i < 40; ++i) {
    s0_vals.push_back(
        bw.LoadAt(pw_k, bw.Add(wlp.iv, bw.ConstI64(i)), SsaType::I64()));
  }
  SsaValueId sum = bw.LoadAt(pw_t, s0_vals[0], SsaType::I64());
  for (int i = 1; i < 40; ++i) {
    sum = bw.Add(sum, s0_vals[static_cast<size_t>(i)]);
  }
  const auto wout = bw.EndLoop(wlp, std::array{bw.Add(wlp.carried[0], sum)});
  bw.Return(wout[0]);
  LambSsaProgram wprog = std::move(bw).Finish();

  const auto wst = OptimizeLambSsa(wprog, opts);

  ASSERT_TRUE(wst.HasValue()) << wst.GetStatus().GetMessage();
  EXPECT_EQ(wst.Value().amac_loops_lowered, 0U);
  EXPECT_TRUE(VerifyLambSsa(wprog).ok());
}

TEST(LambSsaTest, E22PerFunctionUnswitchCapAndInvariantIdempotentCollapse) {
  // 1) Per-function unswitch cap prevents 22x clone cascades in one function.
  {
    LambSsaBuilder b("e22_fn_cap", SsaType::I64(), "e22_fn_cap");
    const SsaValueId p_flag =
        b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    SsaValueId acc = b.ConstI64(0);
    const SsaValueId z = b.ConstI64(0);
    for (int i = 0; i < 10; ++i) {
      auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "uc" + std::to_string(i),
                            z, p_n, std::array{acc}, 1);
      auto iff = b.BeginIf("inv" + std::to_string(i), p_flag,
                           std::array{SsaType::I64()});
      b.BeginElse(iff, std::array{b.Add(lp.carried[0], b.ConstI64(i + 1))});
      const auto br = b.EndIf(iff, std::array{b.Add(lp.carried[0], lp.iv)});
      acc = b.EndLoop(lp, std::array{br[0]})[0];
    }
    b.Return(acc);
    LambSsaProgram prog = std::move(b).Finish();

    const auto st = OptimizeLambSsa(prog);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_LE(st.Value().loop_unswitch, 2U);
    EXPECT_GT(st.Value().loop_unswitch, 0U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
  }

  // 2) `ga.chk` pattern: unswitching `is_single` produces an invariant
  //    OR-reduction loop over group 0; Case C collapses it into a loop-free
  //    `kIf(0 < count)` so no empty induction-only loop survives.
  auto make_ga_chk = [](bool use_and) {
    LambSsaBuilder b(use_and ? "e22_idem_and" : "e22_idem_or", SsaType::Bool(1),
                     "e22_idem");
    const uint8_t a_gid = b.AddAliasDomain("gid", /*readonly=*/true);
    const uint8_t a_st = b.AddAliasDomain("st", /*readonly=*/true);
    const SsaValueId p_gid = b.AddParam(SsaParam{.name = "gid",
                                                 .type = SsaType::Ptr(a_gid),
                                                 .noalias = true,
                                                 .readonly = true});
    const SsaValueId p_st = b.AddParam(SsaParam{.name = "st",
                                                .type = SsaType::Ptr(a_st),
                                                .noalias = true,
                                                .readonly = true});
    const SsaValueId p_single =
        b.AddParam(SsaParam{.name = "is_single", .type = SsaType::Bool(1)});
    const SsaValueId p_limit =
        b.AddParam(SsaParam{.name = "limit", .type = SsaType::I64()});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId init = b.ConstBool(use_and);
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "ga.chk", z, p_n,
                          std::array{init}, 1);
    auto gif = b.BeginIf("gid", p_single, std::array{SsaType::I64()});
    b.BeginElse(gif, std::array{z});
    const SsaValueId g =
        b.EndIf(gif, std::array{b.LoadAt(p_gid, lp.iv, SsaType::I64())})[0];
    const SsaValueId cnt = b.LoadAt(p_st, g, SsaType::I64());
    const SsaValueId cmp =
        b.ICmp(use_and ? SsaCmpPred::kSLe : SsaCmpPred::kSGt, cnt, p_limit);
    const SsaValueId next =
        use_and ? b.And(lp.carried[0], cmp) : b.Or(lp.carried[0], cmp);
    const auto out = b.EndLoop(lp, std::array{next});
    b.Return(out[0]);
    return std::move(b).Finish();
  };

  for (const bool use_and : {false, true}) {
    LambSsaProgram prog = make_ga_chk(use_and);
    const auto st = OptimizeLambSsa(prog);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().loop_unswitch, 1U);
    EXPECT_GE(st.Value().dead_regions_removed, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());

    bool found_collapsed_if = false;
    for (const auto& reg : prog.regions) {
      if (reg.tag == "ga.chk.idem") {
        found_collapsed_if = true;
      }
      if (reg.tag == "gid" && reg.kind == SsaRegionKind::kIf) {
        for (const SsaInstId iid : reg.insts) {
          if (prog.insts[iid].op == SsaOp::kRegion) {
            const auto& child = prog.regions[prog.insts[iid].sub_region];
            EXPECT_NE(child.kind, SsaRegionKind::kLoopVec);
          }
        }
      }
    }
    EXPECT_TRUE(found_collapsed_if);

    if (LambSsaJitEnabled()) {
      auto mod = CompileLambSsaModule(
          prog, jit_detail::JitCompileTier::kTierA,
          use_and ? "e22_idem_and_mod" : "e22_idem_or_mod");
      ASSERT_TRUE(mod.Valid());
      using Fn =
          bool (*)(const int64_t*, const int64_t*, bool, int64_t, int64_t);
      auto fn = reinterpret_cast<Fn>(
          mod.Address(use_and ? "e22_idem_and" : "e22_idem_or"));
      ASSERT_NE(fn, nullptr);
      const std::vector<int64_t> gids = {1, 2, 0, 1};
      const std::vector<int64_t> st_ok = {5, 3, 2};
      const std::vector<int64_t> st_bad0 = {99, 3, 2};
      const std::vector<int64_t> st_bad1 = {5, 99, 2};
      // n == 0 never reads st (must return init even on empty/small table).
      EXPECT_EQ(fn(gids.data(), nullptr, true, 10, 0), use_and);
      EXPECT_EQ(fn(gids.data(), st_ok.data(), true, 10, 4), use_and);
      EXPECT_EQ(fn(gids.data(), st_bad0.data(), true, 10, 4), !use_and);
      EXPECT_EQ(fn(gids.data(), st_bad1.data(), true, 10, 4), use_and);
      EXPECT_EQ(fn(gids.data(), st_bad1.data(), false, 10, 4), !use_and);
    }
  }
}

TEST(LambSsaTest, E22PreservesWorkingSetAndPreLoweredRingMetadata) {
  // 1) `rebuild_uses` keeps the producer of `working_set_bytes_val` alive.
  {
    LambSsaBuilder b("e22_ws_use", SsaType::I64(), "e22_ws_use");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_mask =
        b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId p_ws =
        b.AddParam(SsaParam{.name = "ws", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    // Pure loop whose only consumer is `lp.working_set_bytes_val`.
    auto ws_lp = b.BeginLoop(SsaRegionKind::kLoopVec, "ws_calc", z,
                             b.ConstI64(4), std::array{z}, 1);
    const SsaValueId ws_val =
        b.EndLoop(ws_lp, std::array{b.Add(ws_lp.carried[0], p_ws)})[0];

    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "probe", z, p_n, std::array{z}, 1);
    b.Program().regions[lp.region].working_set_bytes_val = ws_val;
    b.Program().regions[lp.region].l3_per_core_bytes = 512ULL * 1024ULL;
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    const SsaValueId slot = b.And(b.HashInt64(k), p_mask);
    const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions opts;
    opts.target_vec_lanes_64 = 1;
    const auto st = OptimizeLambSsa(prog, opts);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().dead_regions_removed, 0U);
    EXPECT_EQ(st.Value().regime_dispatches_inserted, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
  }

  // 2) `clone_region` copies `working_set_bytes_val`, `l3_per_core_bytes`, and
  //    `pre_lowered_ring` across E22 loop unswitching.
  auto make_unsw_meta = [](bool include_pre_lowered_ring) {
    LambSsaBuilder b("e22_clone_meta", SsaType::I64(), "e22_cm");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_flag =
        b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
    const SsaValueId p_mask =
        b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId p_ws =
        b.AddParam(SsaParam{.name = "ws", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    constexpr uint64_t kCustomL3 = 512ULL * 1024ULL;
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "meta", z, p_n, std::array{z}, 1);
    b.Program().regions[lp.region].working_set_bytes_val = p_ws;
    b.Program().regions[lp.region].l3_per_core_bytes = kCustomL3;
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    SsaValueId add_val = kInvalidSsaValue;
    auto iff = b.BeginIf("mode", p_flag, std::array{SsaType::I64()});
    const SsaValueId slot = b.And(b.HashInt64(k), p_mask);
    const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
    b.BeginElse(iff, std::array{v});
    const SsaValueId v2 = b.LoadAt(p_t, b.And(k, p_mask), SsaType::I64());
    add_val = b.EndIf(iff, std::array{v2})[0];
    if (include_pre_lowered_ring) {
      auto sm = b.BeginAmac("pre_ring", z, b.ConstI64(1), 8, 1, {});
      b.Program().regions[sm.region].pre_lowered_ring = true;
      b.EndAmac(sm, {});
    }
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], add_val)});
    b.Return(out[0]);
    return std::move(b).Finish();
  };

  {
    LambSsaProgram prog = make_unsw_meta(/*include_pre_lowered_ring=*/true);
    LambSsaOptOptions opts;
    opts.enable_micro_buffer = false;
    opts.enable_amac_lower = false;
    const auto st = OptimizeLambSsa(prog, opts);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().loop_unswitch, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
    size_t meta_loops = 0;
    size_t pre_rings = 0;
    auto scan = [&](auto&& self, SsaRegionId rid) -> void {
      const auto& reg = prog.regions[rid];
      if (reg.tag == "meta" || reg.tag == "meta.uf") {
        EXPECT_NE(reg.working_set_bytes_val, kInvalidSsaValue);
        EXPECT_EQ(reg.l3_per_core_bytes, 512ULL * 1024ULL);
        ++meta_loops;
      }
      if (reg.kind == SsaRegionKind::kLoopStateMachine) {
        EXPECT_TRUE(reg.pre_lowered_ring);
        ++pre_rings;
      }
      for (const SsaInstId iid : reg.insts) {
        if (prog.insts[iid].op == SsaOp::kRegion) {
          const SsaRegionId sub = prog.insts[iid].sub_region;
          self(self, sub);
          if (prog.regions[sub].kind == SsaRegionKind::kIf &&
              prog.regions[sub].else_region != kInvalidSsaRegion) {
            self(self, prog.regions[sub].else_region);
          }
        }
      }
    };
    scan(scan, prog.entry_region);
    EXPECT_EQ(meta_loops, 2U);
    EXPECT_EQ(pre_rings, 2U);
  }
}

TEST(LambSsaTest, L25ChainU32PrefetchZeroPrefetchAndNoDeadL26Wrapper) {
  // 1) `kLoopWhile` with `u32` cursor + computed `zext` / sentinel-select in
  //    `chain_pre_insts` widens via ZExt and emits `llvm.prefetch`.
  {
    LambSsaBuilder b("l25_u32_chain", SsaType::I64(), "l25_u32c");
    const uint8_t a_head = b.AddAliasDomain("head", /*readonly=*/true);
    const uint8_t a_nkey = b.AddAliasDomain("nkey", /*readonly=*/true);
    const uint8_t a_nnext = b.AddAliasDomain("nnext", /*readonly=*/true);
    const SsaValueId p_head = b.AddParam(SsaParam{.name = "head",
                                                  .type = SsaType::Ptr(a_head),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nkey = b.AddParam(SsaParam{.name = "nkey",
                                                  .type = SsaType::Ptr(a_nkey),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nnext =
        b.AddParam(SsaParam{.name = "nnext",
                            .type = SsaType::Ptr(a_nnext),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId z32 = b.ConstI(SsaType::U32(), 0);
    const SsaValueId end32 = b.ConstI(SsaType::U32(), UINT32_MAX);
    const GpScratch gp_scr = AddGpScratchParam(b);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "u32c", z, p_n, std::array{z}, 1);
    const SsaValueId head32 = b.LoadAt(p_head, lp.iv, SsaType::U32());
    auto wh = b.BeginWhile("ch32", std::array{head32});
    const SsaValueId cur32 = wh.carried[0];
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur32, end32);
    const SsaValueId safe32 = b.Select(is_end, z32, cur32);
    const SsaValueId safe64 = b.ZExt(safe32, SsaType::I64());
    const SsaValueId ckey = b.LoadAt(p_nkey, safe64, SsaType::I64());
    b.SetInstLocality(ckey, SsaMemLocality::kChained);
    const SsaValueId is_hit = b.ICmp(SsaCmpPred::kEq, ckey, lp.iv);
    b.BreakIf(b.Or(is_end, is_hit), std::array{cur32});
    const SsaValueId nxt32 = b.LoadAt(p_nnext, safe64, SsaType::U32());
    const auto wo = b.EndLoop(wh, std::array{nxt32});
    const SsaValueId found64 = b.ZExt(wo[0], SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], found64)});
    b.Return(out[0]);
    AttachGpScratch(b, lp.region, gp_scr);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions opts;
    opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, opts);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());

    if (LambSsaJitEnabled()) {
      SsaIrDumpCapture dump;
      auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                      "l25_u32c_mod", opts);
      ASSERT_TRUE(mod.Valid());
      using Fn = int64_t (*)(const uint32_t*, const int64_t*, const uint32_t*,
                             int64_t, uint8_t*);
      auto fn = reinterpret_cast<Fn>(mod.Address("l25_u32_chain"));
      ASSERT_NE(fn, nullptr);
      const std::vector<uint32_t> heads = {1, 2, UINT32_MAX};
      const std::vector<int64_t> nkey = {0, 99, 1, 77};
      const std::vector<uint32_t> nnext = {UINT32_MAX, 3, UINT32_MAX,
                                           UINT32_MAX};
      alignas(64) std::array<uint8_t, 2048> scratch{};
      EXPECT_EQ(fn(heads.data(), nkey.data(), nnext.data(), 3, scratch.data()),
                static_cast<int64_t>(UINT32_MAX) + 2 +
                    static_cast<int64_t>(UINT32_MAX));
      const std::string ll = dump.ReadSingleLl("l25_u32c_mod");
      EXPECT_NE(ll.find("llvm.prefetch"), std::string::npos);
    }
  }

  // 2) Counted loop with an irregular load inside `kIf` whose base/index are
  //    available in stage `s` emits `llvm.prefetch` and lowers cleanly.
  {
    LambSsaBuilder b("l25_if_irreg_pf", SsaType::I64(), "l25_ifpf");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "ifpf", z, p_n, std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    auto cif = b.BeginIf("nz", b.ICmp(SsaCmpPred::kSGt, k, z),
                         std::array{SsaType::I64()});
    const SsaValueId v = b.LoadAt(p_t, k, SsaType::I64());
    b.BeginElse(cif, std::array{v});
    const SsaValueId chosen = b.EndIf(cif, std::array{z})[0];
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], chosen)});
    b.Return(out[0]);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions opts;
    opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, opts);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());

    if (LambSsaJitEnabled()) {
      SsaIrDumpCapture dump;
      auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                      "l25_ifpf_mod", opts);
      ASSERT_TRUE(mod.Valid());
      using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t);
      auto fn = reinterpret_cast<Fn>(mod.Address("l25_if_irreg_pf"));
      ASSERT_NE(fn, nullptr);
      const std::vector<int64_t> k_vals = {-1, 2, 0, 1};
      const std::vector<int64_t> t_vals = {10, 20, 30};
      EXPECT_EQ(fn(k_vals.data(), t_vals.data(), 4), 50);
      const std::string ll = dump.ReadSingleLl("l25_ifpf_mod");
      EXPECT_NE(ll.find("llvm.prefetch"), std::string::npos);
    }
  }

  // 3) Zero-prefetch `kIf`-contained irregular load (index computed inside the
  //    `kIf`) fails closed and leaves zero L26 wrapper clones.
  {
    LambSsaBuilder b("l25_zero_pf_l26", SsaType::I64(), "l25_zpf");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId p_ws =
        b.AddParam(SsaParam{.name = "ws", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "zpf", z, p_n, std::array{z}, 1);
    b.Program().regions[lp.region].working_set_bytes_val = p_ws;
    b.Program().regions[lp.region].l3_per_core_bytes = kDefaultL3PerCoreBytes;
    const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
    auto cif = b.BeginIf("nz", b.ICmp(SsaCmpPred::kSGt, k, z),
                         std::array{SsaType::I64()});
    const SsaValueId inner_idx = b.Add(k, b.ConstI64(1));
    const SsaValueId v = b.LoadAt(p_t, inner_idx, SsaType::I64());
    b.BeginElse(cif, std::array{v});
    const SsaValueId chosen = b.EndIf(cif, std::array{z})[0];
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], chosen)});
    b.Return(out[0]);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions opts;
    opts.target_vec_lanes_64 = 1;
    const auto st = OptimizeLambSsa(prog, opts);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
    EXPECT_EQ(st.Value().regime_dispatches_inserted, 0U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
    for (const auto& reg : prog.regions) {
      EXPECT_EQ(reg.tag.find(".l26_amac"), std::string::npos);
      EXPECT_EQ(reg.tag.find(".l26_serial"), std::string::npos);
    }
  }

  // 4) Re-injection prefetch recomputes a multi-operand/diamond pure
  //    `chain_pre_inst` from the *next* carried value `nv` (never reusing the
  //    old hop's `chain_pre_inst`), and rejects `kDec64` indices cleanly.
  {
    LambSsaBuilder b("l25_reinj_next_pf", SsaType::I64(), "l25_rnpf");
    const uint8_t a_head = b.AddAliasDomain("head", /*readonly=*/true);
    const uint8_t a_nkey = b.AddAliasDomain("nkey", /*readonly=*/true);
    const uint8_t a_nnext = b.AddAliasDomain("nnext", /*readonly=*/true);
    const SsaValueId p_head = b.AddParam(SsaParam{.name = "head",
                                                  .type = SsaType::Ptr(a_head),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nkey = b.AddParam(SsaParam{.name = "nkey",
                                                  .type = SsaType::Ptr(a_nkey),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nnext =
        b.AddParam(SsaParam{.name = "nnext",
                            .type = SsaType::Ptr(a_nnext),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId m3 = b.ConstI(SsaType::U32(), 3);
    const SsaValueId end32 = b.ConstI(SsaType::U32(), UINT32_MAX);
    const GpScratch gp_scr = AddGpScratchParam(b);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "rnpf", z, p_n, std::array{z}, 1);
    const SsaValueId head32 = b.LoadAt(p_head, lp.iv, SsaType::U32());
    auto wh = b.BeginWhile("dch", std::array{head32});
    const SsaValueId cur32 = wh.carried[0];
    // Shared pure DAG diamond: `(cur & 3) + (cur & 3)` -> `zext` to `i64`.
    const SsaValueId masked = b.And(cur32, m3);
    const SsaValueId slot32 = b.Add(masked, masked);
    const SsaValueId slot64 = b.ZExt(slot32, SsaType::I64());
    const SsaValueId ckey = b.LoadAt(p_nkey, slot64, SsaType::I64());
    b.SetInstLocality(ckey, SsaMemLocality::kChained);
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur32, end32);
    const SsaValueId is_hit = b.ICmp(SsaCmpPred::kEq, ckey, lp.iv);
    b.BreakIf(b.Or(is_end, is_hit), std::array{cur32});
    const SsaValueId nxt32 = b.LoadAt(p_nnext, slot64, SsaType::U32());
    const auto wo = b.EndLoop(wh, std::array{nxt32});
    const auto out = b.EndLoop(
        lp, std::array{b.Add(lp.carried[0], b.ZExt(wo[0], SsaType::I64()))});
    b.Return(out[0]);
    AttachGpScratch(b, lp.region, gp_scr);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions opts;
    opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, opts);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
    EXPECT_TRUE(VerifyLambSsa(prog).ok());

    // Confirm the re-queue prefetch lives inside `.gp.next` (not
    // unconditionally in `.gp.hop` or `.gp.done`) and its index is recomputed
    // from the hop result (`nxt32`), not the old hop's `slot64`.
    bool checked_reinj_pf = false;
    for (const auto& reg : prog.regions) {
      if (reg.tag == "rnpf.gp.hop" || reg.tag == "rnpf.gp.done") {
        for (const SsaInstId iid : reg.insts) {
          EXPECT_NE(prog.insts[iid].op, SsaOp::kPrefetch)
              << "unexpected prefetch in " << reg.tag;
        }
        continue;
      }
      if (reg.tag != "rnpf.gp.next") continue;
      std::unordered_set<SsaValueId> reinj_defs(reg.insts.begin(),
                                                reg.insts.end());
      for (const SsaInstId iid : reg.insts) {
        if (prog.insts[iid].op != SsaOp::kPrefetch) continue;
        const SsaValueId gep = prog.Operand(iid, 0);
        ASSERT_EQ(prog.insts[gep].op, SsaOp::kGep);
        EXPECT_TRUE(reinj_defs.contains(prog.Operand(gep, 1)))
            << "reinject prefetch reused stale pre-hop index";
        checked_reinj_pf = true;
      }
    }
    EXPECT_TRUE(checked_reinj_pf);
  }

  {
    LambSsaBuilder b("l25_rej_dec64_idx", SsaType::I64(), "l25_dec");
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "decl", z, p_n, std::array{z}, 1);
    const SsaValueId d_idx = b.LoadAt(p_k, lp.iv, SsaType::Dec64(2));
    const SsaValueId v = b.LoadAt(p_t, d_idx, SsaType::I64());
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
    b.Return(out[0]);

    LambSsaProgram prog = std::move(b).Finish();
    LambSsaOptOptions opts;
    opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
    const auto st = OptimizeLambSsa(prog, opts);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().amac_loops_lowered, 0U);
  }
}

TEST(LambSsaTest, P2MultiResultNoDuplicateRegionResultsAndElseParent) {
  LambSsaBuilder b("p2_multi_rr", SsaType::I64(), "p2_multi_rr");
  const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
  const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
  const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                             .type = SsaType::Ptr(a_k),
                                             .noalias = true,
                                             .readonly = true});
  const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                             .type = SsaType::Ptr(a_t),
                                             .noalias = true,
                                             .readonly = true});
  const SsaValueId p_mask =
      b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId p_ws =
      b.AddParam(SsaParam{.name = "ws", .type = SsaType::I64()});
  const SsaValueId p_flag =
      b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool(1)});
  const SsaValueId z = b.ConstI64(0);
  auto lp =
      b.BeginLoop(SsaRegionKind::kLoopVec, "m2", z, p_n, std::array{z, z}, 1);
  b.Program().regions[lp.region].working_set_bytes_val = p_ws;
  b.Program().regions[lp.region].l3_per_core_bytes = kDefaultL3PerCoreBytes;
  const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
  auto iff = b.BeginIf("fl", p_flag, std::array{SsaType::I64()});
  const SsaValueId s1 = b.And(b.HashInt64(k), p_mask);
  b.BeginElse(iff, std::array{s1});
  const SsaValueId slot = b.EndIf(iff, std::array{b.And(k, p_mask)})[0];
  const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
  const auto out = b.EndLoop(
      lp,
      std::array{b.Add(lp.carried[0], v), b.Add(lp.carried[1], b.ConstI64(1))});
  b.Return(b.Add(out[0], out[1]));

  LambSsaProgram prog = std::move(b).Finish();
  LambSsaOptOptions opts;
  opts.target_vec_lanes_64 = 4;
  opts.enable_gvn_dce = false;  // Keep any duplicate kRegionResults visible.
  const auto st = OptimizeLambSsa(prog, opts);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().micro_buffers_inserted, 1U);
  EXPECT_GE(st.Value().regime_dispatches_inserted, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  // Every reachable `kIf` region's `else_region.parent` matches `then.parent`,
  // and no region contains duplicate `kRegionResult(op, aux)` pairs.
  auto check_reg = [&](auto&& self, SsaRegionId rid) -> void {
    const auto& reg = prog.regions[rid];
    std::set<std::pair<SsaValueId, uint32_t>> seen_rr;
    for (const SsaInstId iid : reg.insts) {
      const auto& in = prog.insts[iid];
      if (in.op == SsaOp::kRegionResult && in.op_count == 1U) {
        EXPECT_TRUE(seen_rr.emplace(prog.Operand(iid, 0), in.aux).second)
            << "duplicate kRegionResult in " << reg.tag;
      } else if (in.op == SsaOp::kRegion) {
        const SsaRegionId sub = in.sub_region;
        if (prog.regions[sub].kind == SsaRegionKind::kIf &&
            prog.regions[sub].else_region != kInvalidSsaRegion) {
          EXPECT_EQ(prog.regions[prog.regions[sub].else_region].parent,
                    prog.regions[sub].parent)
              << "else_region.parent mismatch for " << prog.regions[sub].tag;
          self(self, prog.regions[sub].else_region);
        }
        self(self, sub);
      }
    }
  };
  check_reg(check_reg, prog.entry_region);
}

TEST(LambSsaTest, P2LatticeFoldMasksNonCanonicalBoolLikeCodegen) {
  auto make_prog = [](int64_t raw_false, int64_t raw_true) {
    LambSsaBuilder b("p2_bool_mask", SsaType::I64(), "p2_bm");
    const SsaValueId p_x =
        b.AddParam(SsaParam{.name = "x", .type = SsaType::Bool(1)});
    const SsaValueId bf =
        b.Emit(SsaOp::kConstInt, SsaType::Bool(1), {}, raw_false);
    const SsaValueId bt =
        b.Emit(SsaOp::kConstInt, SsaType::Bool(1), {}, raw_true);
    const SsaValueId n_f = b.Not(bf);  // !false -> true (1)
    const SsaValueId n_t = b.Not(bt);  // !true  -> false (0)
    const SsaValueId a_ft = b.And(bf, bt);
    const SsaValueId a_xf = b.And(p_x, bf);  // false (0)
    const SsaValueId a_xt = b.And(p_x, bt);  // p_x
    const SsaValueId o_xt = b.Or(p_x, bt);   // true (1)
    const SsaValueId o_xf = b.Or(p_x, bf);   // p_x
    const SsaValueId x_ft = b.Xor(bf, bt);   // true (1)
    const SsaValueId sel_f =
        b.Select(bf, b.ConstBool(true), b.ConstBool(false));  // false (0)
    const SsaValueId sel_t =
        b.Select(bt, b.ConstBool(true), b.ConstBool(false));  // true (1)
    auto if_f = b.BeginIf("nc_if_f", bf, std::array{SsaType::Bool(1)});
    b.BeginElse(if_f, std::array{b.ConstBool(true)});
    const SsaValueId if_f_res =
        b.EndIf(if_f, std::array{b.ConstBool(false)})[0];  // false (0)
    auto if_t = b.BeginIf("nc_if_t", bt, std::array{SsaType::Bool(1)});
    b.BeginElse(if_t, std::array{b.ConstBool(true)});
    const SsaValueId if_t_res =
        b.EndIf(if_t, std::array{b.ConstBool(false)})[0];  // true (1)
    auto bit = [&](SsaValueId v, int64_t sh) {
      return b.Shl(b.ZExt(v, SsaType::I64()), b.ConstI64(sh));
    };
    SsaValueId res = bit(n_f, 0);
    res = b.Or(res, bit(n_t, 1));
    res = b.Or(res, bit(a_ft, 2));
    res = b.Or(res, bit(a_xf, 3));
    res = b.Or(res, bit(a_xt, 4));
    res = b.Or(res, bit(o_xt, 5));
    res = b.Or(res, bit(o_xf, 6));
    res = b.Or(res, bit(x_ft, 7));
    res = b.Or(res, bit(sel_f, 8));
    res = b.Or(res, bit(sel_t, 9));
    res = b.Or(res, bit(if_f_res, 10));
    res = b.Or(res, bit(if_t_res, 11));
    b.Return(res);
    return std::move(b).Finish();
  };

  LambSsaProgram prog = make_prog(/*raw_false=*/2, /*raw_true=*/3);
  const auto st = OptimizeLambSsa(prog);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GT(st.Value().constants_folded, 0U);
  EXPECT_GE(st.Value().dead_regions_removed, 2U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  LambSsaOptOptions no_opt;
  no_opt.enable_lattice_fold = false;
  auto mod_opt = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                      "p2_bm_opt");
  auto mod_raw = CompileLambSsaModule(
      make_prog(2, 3), jit_detail::JitCompileTier::kTierD, "p2_bm_raw", no_opt);
  ASSERT_TRUE(mod_opt.Valid());
  ASSERT_TRUE(mod_raw.Valid());
  using Fn = int64_t (*)(bool);
  auto fn_opt = reinterpret_cast<Fn>(mod_opt.Address("p2_bool_mask"));
  auto fn_raw = reinterpret_cast<Fn>(mod_raw.Address("p2_bool_mask"));
  ASSERT_NE(fn_opt, nullptr);
  ASSERT_NE(fn_raw, nullptr);
  EXPECT_EQ(fn_opt(false), fn_raw(false));
  EXPECT_EQ(fn_opt(true), fn_raw(true));
  EXPECT_EQ(fn_opt(false),
            (1 << 0) | (1 << 5) | (1 << 7) | (1 << 9) | (1 << 11));
  EXPECT_EQ(fn_opt(true), (1 << 0) | (1 << 4) | (1 << 5) | (1 << 6) | (1 << 7) |
                              (1 << 9) | (1 << 11));
}

TEST(LambSsaTest, GvnDoesNotCommuteHashCombine64) {
  LambSsaBuilder b("gvn_hash_combine_order", SsaType::I64(), "gvn_hc");
  const SsaValueId p_kh =
      b.AddParam(SsaParam{.name = "kh", .type = SsaType::I64()});
  const SsaValueId p_h =
      b.AddParam(SsaParam{.name = "h", .type = SsaType::I64()});
  // `p_h > p_kh` by SsaValueId so GVN would previously swap operands.
  ASSERT_GT(p_h, p_kh);
  const SsaValueId hc = b.HashCombine64(p_h, p_kh);
  b.Return(hc);

  LambSsaProgram prog = std::move(b).Finish();
  const auto st = OptimizeLambSsa(prog);

  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_TRUE(VerifyLambSsa(prog).ok());
  EXPECT_EQ(prog.Operand(hc, 0), p_h);
  EXPECT_EQ(prog.Operand(hc, 1), p_kh);

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  auto mod = CompileLambSsaModule(prog, jit_detail::JitCompileTier::kTierA,
                                  "gvn_hc_mod");
  ASSERT_TRUE(mod.Valid());
  using Fn = int64_t (*)(int64_t, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("gvn_hash_combine_order"));
  ASSERT_NE(fn, nullptr);
  constexpr uint64_t kSeed = 0x9E3779B97F4A7C15ULL;
  const uint64_t kh = 12345ULL;
  const uint64_t expected =
      kSeed ^ (kh + kSeed + (kSeed << 6U) + (kSeed >> 2U));
  EXPECT_EQ(static_cast<uint64_t>(
                fn(static_cast<int64_t>(kh), static_cast<int64_t>(kSeed))),
            expected);
}

TEST(LambSsaTest, E21DoubleRangeKnownBitsAndIntRangeLattice) {
  auto count_op = [](const LambSsaProgram& prog, SsaOp op) -> size_t {
    size_t n = 0;
    auto walk = [&](auto&& self, SsaRegionId rid) -> void {
      for (const SsaInstId id : prog.regions[rid].insts) {
        if (prog.insts[id].op == op) ++n;
        if (prog.insts[id].op == SsaOp::kRegion) {
          const SsaRegionId sub = prog.insts[id].sub_region;
          self(self, sub);
          if (prog.regions[sub].kind == SsaRegionKind::kIf &&
              prog.regions[sub].else_region != kInvalidSsaRegion) {
            self(self, prog.regions[sub].else_region);
          }
        }
      }
    };
    walk(walk, prog.entry_region);
    return n;
  };

  // 1. Trivial constant FP comparisons must NOT inflate double_range_proven.
  {
    LambSsaBuilder b("e21_trivial_fp_const", SsaType::Bool(1), "e21_tc");
    const SsaValueId c1 = b.ConstF64(1.0);
    const SsaValueId c2 = b.ConstF64(2.0);
    const SsaValueId cmp = b.FCmp(SsaCmpPred::kOLt, c1, c2);
    const SsaValueId fin = b.IsFinite(b.BitCast(c1, SsaType::I64()));
    b.Return(b.And(cmp, fin));

    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_EQ(st.Value().double_range_proven, 0U);
    EXPECT_GE(st.Value().const_cmp_folded, 2U);
  }

  // 2. KnownBits folding: (x|0xF)&0xF==0xF, (x&1)&2==0, (x&0xF)==0x10->false,
  //    ((zext u8)->i64)>>8==0, xor/shl/select.
  {
    LambSsaBuilder b("e21_known_bits", SsaType::I64(), "e21_kb");
    const SsaValueId x =
        b.AddParam(SsaParam{.name = "x", .type = SsaType::I64()});
    const SsaValueId u =
        b.AddParam(SsaParam{.name = "u", .type = SsaType::U8()});
    const SsaValueId cond =
        b.AddParam(SsaParam{.name = "c", .type = SsaType::Bool(1)});
    const SsaValueId low_f = b.And(b.Or(x, b.ConstI64(0xF)), b.ConstI64(0xF));
    const SsaValueId zero_a = b.And(b.And(x, b.ConstI64(1)), b.ConstI64(2));
    const SsaValueId disj_eq =
        b.ICmp(SsaCmpPred::kEq, b.And(x, b.ConstI64(0xF)), b.ConstI64(0x10));
    const SsaValueId disj_ne =
        b.ICmp(SsaCmpPred::kNe, b.And(x, b.ConstI64(0xF)), b.ConstI64(0x10));
    const SsaValueId zu = b.ZExt(u, SsaType::I64());
    const SsaValueId shifted = b.LShr(zu, b.ConstI64(8));
    const SsaValueId xor_k = b.And(
        b.Xor(b.Or(x, b.ConstI64(0x2)), b.And(x, b.ConstI64(~int64_t{0x2}))),
        b.ConstI64(0x2));
    const SsaValueId shl_eq =
        b.ICmp(SsaCmpPred::kEq, b.Shl(x, b.ConstI64(2)), b.ConstI64(1));
    const SsaValueId sel =
        b.Select(cond, b.And(x, b.ConstI64(0x3)), b.And(x, b.ConstI64(0x7)));
    const SsaValueId sel_cmp = b.ICmp(SsaCmpPred::kSLt, sel, b.ConstI64(8));
    SsaValueId out = b.Add(low_f, zero_a);
    out = b.Add(out, shifted);
    out = b.Add(out, xor_k);
    out = b.Add(out, b.ZExt(shl_eq, SsaType::I64()));
    out = b.Add(out, b.ZExt(disj_eq, SsaType::I64()));
    out = b.Add(out, b.ZExt(disj_ne, SsaType::I64()));
    out = b.Add(out, b.ZExt(sel_cmp, SsaType::I64()));
    b.Return(out);

    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
    EXPECT_EQ(count_op(prog, SsaOp::kICmp), 0U);
    EXPECT_EQ(prog.insts[low_f].op, SsaOp::kConstInt);
    EXPECT_EQ(prog.insts[low_f].imm, 0xF);
    EXPECT_EQ(prog.insts[zero_a].op, SsaOp::kConstInt);
    EXPECT_EQ(prog.insts[zero_a].imm, 0);
    EXPECT_EQ(prog.insts[shifted].op, SsaOp::kConstInt);
    EXPECT_EQ(prog.insts[shifted].imm, 0);
    EXPECT_EQ(prog.insts[xor_k].op, SsaOp::kConstInt);
    EXPECT_EQ(prog.insts[xor_k].imm, 0x2);
    EXPECT_EQ(prog.insts[shl_eq].imm, 0);
    EXPECT_EQ(prog.insts[disj_eq].imm, 0);
    EXPECT_EQ(prog.insts[disj_ne].imm, 1);
    EXPECT_EQ(prog.insts[sel_cmp].imm, 1);
  }

  // 3. IntRange kMul/IV bounds elide safe checked overflow, while
  //    INT64_MIN * -1 and loop-carried values stay conservatively checked.
  {
    LambSsaBuilder b("e21_int_range_iv", SsaType::I64(), "e21_ir");
    const SsaValueId p_a =
        b.AddParam(SsaParam{.name = "a", .type = SsaType::I64()});
    const SsaValueId p_init =
        b.AddParam(SsaParam{.name = "init", .type = SsaType::I64()});
    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "iv", b.ConstI64(0),
                          b.ConstI64(100), std::array{b.ConstI64(0)}, 4);
    const SsaValueId safe_mul =
        b.Mul(lp.iv, b.ConstI64(10), SsaCheckMode::kCheckedOvf);
    const SsaValueId safe_and = b.And(p_a, b.ConstI64(0xFF));
    const SsaValueId safe_add =
        b.Add(safe_mul, safe_and, SsaCheckMode::kCheckedOvf);
    // Loop-carried value starts at 0, but must NOT be assumed constant 0.
    const SsaValueId carried_mul =
        b.Mul(lp.carried[0], b.ConstI64(10), SsaCheckMode::kCheckedOvf);
    const SsaValueId next = b.Add(safe_add, carried_mul);
    const auto out = b.EndLoop(lp, std::array{next});

    // INT64_MIN * -1 can overflow signed i64; must remain kCheckedOvf.
    auto neg_if =
        b.BeginIf("le_zero", b.ICmp(SsaCmpPred::kSLe, p_init, b.ConstI64(0)),
                  std::array{SsaType::I64()});
    const SsaValueId risky_mul =
        b.Mul(p_init, b.ConstI64(-1), SsaCheckMode::kCheckedOvf);
    b.BeginElse(neg_if, std::array{risky_mul});
    const SsaValueId res = b.EndIf(neg_if, std::array{p_init})[0];
    b.Return(b.Add(out[0], res));

    LambSsaProgram prog = std::move(b).Finish();
    const auto st = OptimizeLambSsa(prog);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
    EXPECT_GE(st.Value().ovf_checks_elided, 2U);
    EXPECT_EQ(prog.insts[safe_mul].check_mode, SsaCheckMode::kNsw);
    EXPECT_EQ(prog.insts[safe_add].check_mode, SsaCheckMode::kNsw);
    EXPECT_EQ(prog.insts[carried_mul].check_mode, SsaCheckMode::kCheckedOvf);
    EXPECT_EQ(prog.insts[risky_mul].check_mode, SsaCheckMode::kCheckedOvf);
  }

  // 4. DoubleRange overflow / NaN / div-by-zero / -0.0 / ±Inf soundness and
  //    path-sensitive kIf narrowing (incl. NaN falling into else of OLT/OEQ).
  auto make_fp_prog = []() {
    LambSsaBuilder b("e21_fp_lattice", SsaType::I64(), "e21_fp");
    const SsaValueId x =
        b.AddParam(SsaParam{.name = "x", .type = SsaType::F64()});
    const SsaValueId y =
        b.AddParam(SsaParam{.name = "y", .type = SsaType::F64()});
    const SsaValueId i32 =
        b.AddParam(SsaParam{.name = "i", .type = SsaType::I32()});

    // Narrow x via nested checks: x >= 0.0 && x <= 10.0 => x+x finite, no NaN.
    auto ge0 = b.BeginIf("ge0", b.FCmp(SsaCmpPred::kOGe, x, b.ConstF64(0.0)),
                         std::array{SsaType::I64()});
    auto le10 = b.BeginIf("le10", b.FCmp(SsaCmpPred::kOLe, x, b.ConstF64(10.0)),
                          std::array{SsaType::I64()});
    const SsaValueId xx = b.FAdd(x, x);
    const SsaValueId fin_xx = b.IsFinite(b.BitCast(xx, SsaType::I64()));
    const SsaValueId lt0_x = b.FCmp(SsaCmpPred::kOLt, x, b.ConstF64(0.0));
    const SsaValueId eq_self = b.FCmp(SsaCmpPred::kOEq, x, x);
    const SsaValueId abs_lt0 =
        b.FCmp(SsaCmpPred::kOLt, b.FAbs(x), b.ConstF64(0.0));
    const SsaValueId bit0 = b.ZExt(fin_xx, SsaType::I64());
    const SsaValueId bit1 = b.Shl(b.ZExt(lt0_x, SsaType::I64()), b.ConstI64(1));
    const SsaValueId bit2 =
        b.Shl(b.ZExt(eq_self, SsaType::I64()), b.ConstI64(2));
    const SsaValueId bit3 =
        b.Shl(b.ZExt(abs_lt0, SsaType::I64()), b.ConstI64(3));
    b.BeginElse(le10, std::array{b.Or(b.Or(bit0, bit1), b.Or(bit2, bit3))});
    // Inside else of le10, x is already proven non-NaN by ge0 -> x > 10.0!
    const SsaValueId le10_again = b.FCmp(SsaCmpPred::kOLe, x, b.ConstF64(10.0));
    const SsaValueId b_else_le10 =
        b.Shl(b.ZExt(le10_again, SsaType::I64()), b.ConstI64(4));
    const SsaValueId r_ge0 = b.EndIf(le10, std::array{b_else_le10})[0];
    b.BeginElse(ge0, std::array{r_ge0});
    // NaN enters else of OGe! `x == x` must remain false for NaN.
    const SsaValueId nan_eq_self = b.FCmp(SsaCmpPred::kOEq, x, x);
    const SsaValueId r_x =
        b.EndIf(ge0, std::array{b.Shl(b.ZExt(nan_eq_self, SsaType::I64()),
                                      b.ConstI64(5))})[0];

    // Overflowing DBL_MAX + DBL_MAX and 0.0 / 0.0 and y / [-1,1] stay unproved.
    const SsaValueId dmax = b.ConstF64(std::numeric_limits<double>::max());
    const SsaValueId ovf_sum = b.FAdd(dmax, dmax);
    const SsaValueId ovf_fin = b.IsFinite(b.BitCast(ovf_sum, SsaType::I64()));
    const SsaValueId zero_div = b.FDiv(b.ConstF64(0.0), y);
    const SsaValueId zdiv_eq = b.FCmp(SsaCmpPred::kOEq, zero_div, zero_div);
    auto ge_max = b.BeginIf("ge_max", b.FCmp(SsaCmpPred::kOGe, x, dmax),
                            std::array{SsaType::I64()});
    const SsaValueId x_ovf_fin =
        b.IsFinite(b.BitCast(b.FAdd(x, x), SsaType::I64()));
    b.BeginElse(ge_max, std::array{b.Shl(b.ZExt(x_ovf_fin, SsaType::I64()),
                                         b.ConstI64(11))});
    const SsaValueId r_ovf = b.EndIf(ge_max, std::array{b.ConstI64(0)})[0];
    // Ordered self-check inside `if (y < 5.0) ... else`: NaN takes else!
    auto lt5 = b.BeginIf("lt5", b.FCmp(SsaCmpPred::kOLt, y, b.ConstF64(5.0)),
                         std::array{SsaType::I64()});
    b.BeginElse(lt5, std::array{b.ConstI64(0)});
    const SsaValueId y_self_else = b.FCmp(SsaCmpPred::kOEq, y, y);
    const SsaValueId r_y =
        b.EndIf(lt5, std::array{b.Shl(b.ZExt(y_self_else, SsaType::I64()),
                                      b.ConstI64(6))})[0];
    // SIToFP(i32) is always finite non-NaN.
    const SsaValueId fp_i = b.SIToFP(i32, SsaType::F64());
    const SsaValueId fp_i_ord = b.FCmp(SsaCmpPred::kOrd, fp_i, fp_i);
    // -0.0 == +0.0 narrowing must keep -0.0 compatible.
    auto eq0 = b.BeginIf("eq0", b.FCmp(SsaCmpPred::kOEq, y, b.ConstF64(0.0)),
                         std::array{SsaType::I64()});
    const SsaValueId y_eq_neg0 = b.FCmp(SsaCmpPred::kOEq, y, b.ConstF64(-0.0));
    b.BeginElse(eq0, std::array{b.Shl(b.ZExt(y_eq_neg0, SsaType::I64()),
                                      b.ConstI64(7))});
    const SsaValueId r_eq0 = b.EndIf(eq0, std::array{b.ConstI64(0)})[0];

    SsaValueId out = b.Or(r_x, r_y);
    out = b.Or(out, r_eq0);
    out = b.Or(out, r_ovf);
    out = b.Or(out, b.Shl(b.ZExt(ovf_fin, SsaType::I64()), b.ConstI64(8)));
    out = b.Or(out, b.Shl(b.ZExt(zdiv_eq, SsaType::I64()), b.ConstI64(9)));
    out = b.Or(out, b.Shl(b.ZExt(fp_i_ord, SsaType::I64()), b.ConstI64(10)));
    b.Return(out);
    return std::move(b).Finish();
  };

  LambSsaProgram fp_prog = make_fp_prog();
  const auto fp_st = OptimizeLambSsa(fp_prog);
  ASSERT_TRUE(fp_st.HasValue()) << fp_st.GetStatus().GetMessage();
  EXPECT_TRUE(VerifyLambSsa(fp_prog).ok());
  EXPECT_GE(fp_st.Value().double_range_proven, 6U);

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  SsaIrDumpCapture cap;
  LambSsaOptOptions no_opt;
  no_opt.enable_lattice_fold = false;
  auto mod_opt = CompileLambSsaModule(
      make_fp_prog(), jit_detail::JitCompileTier::kTierB, "e21_fp_opt");
  auto mod_raw = CompileLambSsaModule(
      make_fp_prog(), jit_detail::JitCompileTier::kTierD, "e21_fp_raw", no_opt);
  ASSERT_TRUE(mod_opt.Valid());
  ASSERT_TRUE(mod_raw.Valid());

  const std::string ll = cap.ReadSingleLl("e21_fp_opt");
  ASSERT_FALSE(ll.empty());
  for (const std::string_view bad :
       {" fast ", " reassoc ", " contract ", " nsz ", " nnan ", " ninf "}) {
    EXPECT_EQ(ll.find(bad), std::string::npos) << "unexpected FMF " << bad;
  }

  using Fn = int64_t (*)(double, double, int32_t);
  auto fn_opt = reinterpret_cast<Fn>(mod_opt.Address("e21_fp_lattice"));
  auto fn_raw = reinterpret_cast<Fn>(mod_raw.Address("e21_fp_lattice"));
  ASSERT_NE(fn_opt, nullptr);
  ASSERT_NE(fn_raw, nullptr);
  const double nan = std::numeric_limits<double>::quiet_NaN();
  const double inf = std::numeric_limits<double>::infinity();
  const double sub = std::numeric_limits<double>::denorm_min();
  const double dmax = std::numeric_limits<double>::max();
  const std::array<double, 9> vals{nan, -inf, -0.0, +0.0, sub,
                                   5.0, 12.0, dmax, inf};
  for (const double xv : vals) {
    for (const double yv : vals) {
      for (const int32_t iv : {INT32_MIN, -1, 0, 1, INT32_MAX}) {
        EXPECT_EQ(fn_opt(xv, yv, iv), fn_raw(xv, yv, iv))
            << "mismatch for x=" << xv << " y=" << yv << " i=" << iv;
      }
    }
  }

  // 5. Regression checks for signed/unsigned narrowing & comparison soundness:
  //    (a) else of `x ult 10` on i64 admits x = -1 and INT64_MIN (must not fold
  //        `x slt 0` to false or elide `x - 1` kCheckedOvf);
  //    (b) `x ult 250` on i8 admits x = -56 (200u);
  //    (c) `u8 slt 0` and `bool slt 0` follow LLVM signless comparisons (must
  //        not fold to false).
  {
    auto make_signed_unsigned_prog = []() {
      LambSsaBuilder b("e21_signed_unsigned_reg", SsaType::I64(), "e21_sur");
      const SsaValueId xi64 =
          b.AddParam(SsaParam{.name = "xi64", .type = SsaType::I64()});
      const SsaValueId xi8 =
          b.AddParam(SsaParam{.name = "xi8", .type = SsaType::I8()});
      const SsaValueId xu8 =
          b.AddParam(SsaParam{.name = "xu8", .type = SsaType::U8()});
      const SsaValueId xb =
          b.AddParam(SsaParam{.name = "xb", .type = SsaType::Bool(1)});

      auto ult10 =
          b.BeginIf("ult10", b.ICmp(SsaCmpPred::kULt, xi64, b.ConstI64(10)),
                    std::array{SsaType::I64(), SsaType::I64()});
      b.BeginElse(ult10, std::array{b.ConstI64(0), b.ConstI64(0)});
      const SsaValueId neg_after_ult =
          b.ICmp(SsaCmpPred::kSLt, xi64, b.ConstI64(0));
      const SsaValueId sub_after_ult =
          b.Sub(xi64, b.ConstI64(1), SsaCheckMode::kCheckedOvf);
      const auto r_ult10 = b.EndIf(
          ult10,
          std::array{b.ZExt(neg_after_ult, SsaType::I64()), sub_after_ult});

      auto i8_ult = b.BeginIf(
          "i8_ult", b.ICmp(SsaCmpPred::kULt, xi8, b.ConstI(SsaType::I8(), -6)),
          std::array{SsaType::I64()});
      const SsaValueId i8_neg =
          b.ICmp(SsaCmpPred::kSLt, xi8, b.ConstI(SsaType::I8(), 0));
      b.BeginElse(i8_ult, std::array{b.ZExt(i8_neg, SsaType::I64())});
      const SsaValueId r_i8 = b.EndIf(i8_ult, std::array{b.ConstI64(0)})[0];

      const SsaValueId u8_slt =
          b.ICmp(SsaCmpPred::kSLt, xu8, b.ConstI(SsaType::U8(), 0));
      const SsaValueId b_slt = b.ICmp(SsaCmpPred::kSLt, xb, b.ConstBool(false));

      SsaValueId out = r_ult10[0];
      out = b.Or(out, b.Shl(r_i8, b.ConstI64(1)));
      out = b.Or(out, b.Shl(b.ZExt(u8_slt, SsaType::I64()), b.ConstI64(2)));
      out = b.Or(out, b.Shl(b.ZExt(b_slt, SsaType::I64()), b.ConstI64(3)));
      out = b.Xor(out, b.And(r_ult10[1], b.ConstI64(0x10)));
      b.Return(out);
      return std::move(b).Finish();
    };

    LambSsaProgram reg_prog = make_signed_unsigned_prog();
    const auto st = OptimizeLambSsa(reg_prog);
    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_TRUE(VerifyLambSsa(reg_prog).ok());
    EXPECT_EQ(count_op(reg_prog, SsaOp::kICmp), 6U);
    bool saw_checked_sub = false;
    for (const auto& in : reg_prog.insts) {
      if (in.op == SsaOp::kSub && in.check_mode == SsaCheckMode::kCheckedOvf) {
        saw_checked_sub = true;
      }
    }
    EXPECT_TRUE(saw_checked_sub);

    auto mod_opt =
        CompileLambSsaModule(make_signed_unsigned_prog(),
                             jit_detail::JitCompileTier::kTierB, "e21_sur_opt");
    auto mod_raw =
        CompileLambSsaModule(make_signed_unsigned_prog(),
                             jit_detail::JitCompileTier::kTierD, "e21_sur_raw");
    ASSERT_TRUE(mod_opt.Valid());
    ASSERT_TRUE(mod_raw.Valid());
    using RegFn = int64_t (*)(int64_t, int8_t, uint8_t, bool);
    auto fn_opt =
        reinterpret_cast<RegFn>(mod_opt.Address("e21_signed_unsigned_reg"));
    auto fn_raw =
        reinterpret_cast<RegFn>(mod_raw.Address("e21_signed_unsigned_reg"));
    ASSERT_NE(fn_opt, nullptr);
    ASSERT_NE(fn_raw, nullptr);
    for (const int64_t xi64 : {INT64_MIN, int64_t{-1}, int64_t{0}, int64_t{9},
                               int64_t{10}, INT64_MAX}) {
      for (const int8_t xi8 :
           {int8_t{-128}, int8_t{-56}, int8_t{0}, int8_t{127}}) {
        for (const uint8_t xu8 : {uint8_t{0}, uint8_t{127}, uint8_t{200}}) {
          for (const bool xb : {false, true}) {
            EXPECT_EQ(fn_opt(xi64, xi8, xu8, xb), fn_raw(xi64, xi8, xu8, xb))
                << "xi64=" << xi64 << " xi8=" << static_cast<int>(xi8)
                << " xu8=" << static_cast<int>(xu8) << " xb=" << xb;
          }
        }
      }
    }
    EXPECT_EQ(fn_opt(-1, -56, 200, true), 0x1F);
    EXPECT_EQ(fn_opt(INT64_MIN, -56, 200, true), 0x1F);
  }
}

TEST(LambSsaTest, P15EmitsDurableL25AmacAndMbufLoopMetadata) {
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  auto make_lookup = [](std::string_view name, bool tiled) {
    LambSsaBuilder b(std::string(name), SsaType::I64(), std::string(name));
    const uint8_t a_k = b.AddAliasDomain("k", /*readonly=*/true);
    const uint8_t a_t = b.AddAliasDomain("t", /*readonly=*/true);
    const SsaValueId p_k = b.AddParam(SsaParam{.name = "k",
                                               .type = SsaType::Ptr(a_k),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_t = b.AddParam(SsaParam{.name = "t",
                                               .type = SsaType::Ptr(a_t),
                                               .noalias = true,
                                               .readonly = true});
    const SsaValueId p_mask =
        b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    if (tiled) {
      auto tl = b.BeginLoop(SsaRegionKind::kLoopTile, "t", z, p_n,
                            std::array{z}, 1, /*tile_rows=*/64);
      const SsaValueId rem = b.Sub(p_n, tl.iv);
      const SsaValueId c64 = b.ConstI64(64);
      const SsaValueId t_end =
          b.Add(tl.iv, b.Select(b.ICmp(SsaCmpPred::kULt, rem, c64), rem, c64));
      auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "v", tl.iv, t_end,
                            std::array{tl.carried[0]}, 1);
      const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
      const SsaValueId slot = b.And(b.HashInt64(k), p_mask);
      const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
      const auto vo = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
      const auto to = b.EndLoop(tl, vo);
      b.Return(to[0]);
    } else {
      auto lp =
          b.BeginLoop(SsaRegionKind::kLoopVec, "v", z, p_n, std::array{z}, 1);
      const SsaValueId k = b.LoadAt(p_k, lp.iv, SsaType::I64());
      const SsaValueId slot = b.And(b.HashInt64(k), p_mask);
      const SsaValueId v = b.LoadAt(p_t, slot, SsaType::I64());
      const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], v)});
      b.Return(out[0]);
    }
    return std::move(b).Finish();
  };

  auto make_chain = []() {
    LambSsaBuilder b("p15_chain", SsaType::I64(), "p15_chain");
    const GpScratch gp_scr = AddGpScratchParam(b);
    const uint8_t a_head = b.AddAliasDomain("head", /*readonly=*/true);
    const uint8_t a_nkey = b.AddAliasDomain("nkey", /*readonly=*/true);
    const uint8_t a_nnext = b.AddAliasDomain("nnext", /*readonly=*/true);
    const SsaValueId p_head = b.AddParam(SsaParam{.name = "head",
                                                  .type = SsaType::Ptr(a_head),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nkey = b.AddParam(SsaParam{.name = "nkey",
                                                  .type = SsaType::Ptr(a_nkey),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nnext =
        b.AddParam(SsaParam{.name = "nnext",
                            .type = SsaType::Ptr(a_nnext),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId z32 = b.ConstI(SsaType::U32(), 0);
    const SsaValueId end32 = b.ConstI(SsaType::U32(), UINT32_MAX);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "ch", z, p_n, std::array{z}, 1);
    const SsaValueId head32 = b.LoadAt(p_head, lp.iv, SsaType::U32());
    auto wh = b.BeginWhile("cw", std::array{head32});
    const SsaValueId cur32 = wh.carried[0];
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur32, end32);
    const SsaValueId safe64 =
        b.ZExt(b.Select(is_end, z32, cur32), SsaType::I64());
    const SsaValueId ckey = b.LoadAt(p_nkey, safe64, SsaType::I64());
    b.SetInstLocality(ckey, SsaMemLocality::kChained);
    const SsaValueId is_hit = b.ICmp(SsaCmpPred::kEq, ckey, lp.iv);
    b.BreakIf(b.Or(is_end, is_hit), std::array{cur32});
    const SsaValueId nxt32 = b.LoadAt(p_nnext, safe64, SsaType::U32());
    const auto wo = b.EndLoop(wh, std::array{nxt32});
    const auto out = b.EndLoop(
        lp, std::array{b.Add(lp.carried[0], b.ZExt(wo[0], SsaType::I64()))});
    b.Return(out[0]);
    AttachGpScratch(b, lp.region, gp_scr);
    return std::move(b).Finish();
  };

  SsaIrDumpCapture cap;
  LambSsaOptOptions mbuf_opts;
  mbuf_opts.target_vec_lanes_64 = 4;
  auto mbuf_mod = CompileLambSsaModule(make_lookup("p15_mbuf", /*tiled=*/true),
                                       jit_detail::JitCompileTier::kTierA,
                                       "p15_mbuf", mbuf_opts);
  ASSERT_TRUE(mbuf_mod.Valid());
  const std::string mbuf_ll = cap.ReadSingleLl("p15_mbuf");
  EXPECT_NE(mbuf_ll.find("!\"tinylamb.l25.mbuf\""), std::string::npos);
  EXPECT_NE(mbuf_ll.find("!llvm.loop"), std::string::npos);

  LambSsaOptOptions amac_opts;
  amac_opts.target_vec_lanes_64 = 4;
  amac_opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  auto amac_mod = CompileLambSsaModule(make_lookup("p15_amac", /*tiled=*/false),
                                       jit_detail::JitCompileTier::kTierA,
                                       "p15_amac", amac_opts);
  ASSERT_TRUE(amac_mod.Valid());
  const std::string amac_ll = cap.ReadSingleLl("p15_amac");
  EXPECT_NE(amac_ll.find("!\"tinylamb.l25.amac\""), std::string::npos);
  EXPECT_NE(amac_ll.find("!llvm.loop"), std::string::npos);

  auto chain_mod = CompileLambSsaModule(
      make_chain(), jit_detail::JitCompileTier::kTierA, "p15_chain", amac_opts);
  ASSERT_TRUE(chain_mod.Valid());
  const std::string chain_ll = cap.ReadSingleLl("p15_chain");
  EXPECT_NE(chain_ll.find("!\"tinylamb.l25.amac\""), std::string::npos);
  EXPECT_NE(chain_ll.find("!llvm.loop"), std::string::npos);

  // Hand-built BeginAmac must NOT claim to be L25-auto-lowered.
  LambSsaBuilder manual("p15_manual", SsaType::I64(), "p15_manual");
  const uint8_t a_m = manual.AddAliasDomain("m", /*readonly=*/true);
  const SsaValueId pm = manual.AddParam(SsaParam{.name = "m",
                                                 .type = SsaType::Ptr(a_m),
                                                 .noalias = true,
                                                 .readonly = true});
  const SsaValueId pn =
      manual.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId mz = manual.ConstI64(0);
  auto am = manual.BeginAmac("man", mz, pn, 8, 2, std::array{mz});
  manual.SetRegion(am.stages[0]);
  manual.Prefetch(manual.Gep(pm, am.stage_ivs[0], 8), false, 1);
  manual.Yield({});
  manual.SetRegion(am.stages[1]);
  manual.Yield(std::array{manual.Add(
      am.carried[0], manual.LoadAt(pm, am.stage_ivs[1], SsaType::I64()))});
  const auto mout = manual.EndAmac(am, std::array{am.carried[0]});
  manual.Return(mout[0]);
  auto manual_mod =
      CompileLambSsaModule(std::move(manual).Finish(),
                           jit_detail::JitCompileTier::kTierA, "p15_manual");
  ASSERT_TRUE(manual_mod.Valid());
  const std::string manual_ll = cap.ReadSingleLl("p15_manual");
  EXPECT_EQ(manual_ll.find("!\"tinylamb.l25.amac\""), std::string::npos);
}

TEST(LambSsaTest, E7aConstSliceValidationAndHelperShift) {
  constexpr std::string_view kText = "constant_slice_helper_shift_payload";
  std::vector<uint8_t> raw(sizeof(int64_t) + kText.size(), 0U);
  const auto len = static_cast<int64_t>(kText.size());
  std::memcpy(raw.data(), &len, sizeof(len));
  std::memcpy(raw.data() + sizeof(len), kText.data(), kText.size());
  const std::array<uint8_t, 4> pfx{
      static_cast<uint8_t>(kText[0]), static_cast<uint8_t>(kText[1]),
      static_cast<uint8_t>(kText[2]), static_cast<uint8_t>(kText[3])};

  LambSsaBuilder hb("slice_helper", SsaType::Ptr());
  const uint8_t h_dom = hb.AddAliasDomain("in", /*readonly=*/true);
  const uint32_t str_tid = hb.AddConstTableBytes("h.str", raw, h_dom);
  const uint32_t sl_tid =
      hb.AddConstSlice("h.slice", str_tid, sizeof(int64_t),
                       static_cast<uint32_t>(kText.size()), pfx, h_dom);
  hb.Return(hb.ConstTablePtr(sl_tid, h_dom));
  LambSsaProgram helper = std::move(hb).Finish();
  ASSERT_TRUE(VerifyLambSsa(helper).ok());

  LambSsaBuilder parent("slice_parent", SsaType::Ptr());
  const uint8_t p_dom = parent.AddAliasDomain("in", /*readonly=*/true);
  (void)parent.AddConstTable64("pad", {1, 2}, p_dom);
  const uint32_t hid = parent.AddHelper(std::move(helper));
  parent.Return(parent.CallInternal(hid, {}, SsaType::Ptr(p_dom)));
  LambSsaProgram prog = std::move(parent).Finish();
  ASSERT_TRUE(VerifyLambSsa(prog).ok());
  ASSERT_EQ(prog.const_tables.size(), 3U);
  EXPECT_EQ(prog.const_tables[2].slice_target, 1U);

  // Reject out-of-bounds target/offset/length, inline-length payloads, and
  // un-hoisted helper slice_target referencing parent const_tables.
  LambSsaBuilder bad("bad_slice", SsaType::Ptr());
  const uint8_t b_dom = bad.AddAliasDomain("in", /*readonly=*/true);
  const uint32_t b_str = bad.AddConstTableBytes("b.str", raw, b_dom);
  (void)bad.AddConstSlice("b.short", b_str, sizeof(int64_t), 12U, pfx, b_dom);
  bad.Return(bad.ConstNullPtr());
  EXPECT_FALSE(VerifyLambSsa(std::move(bad).Finish()).ok());

  LambSsaBuilder bad_off("bad_off", SsaType::Ptr());
  const uint8_t bo_dom = bad_off.AddAliasDomain("in", /*readonly=*/true);
  const uint32_t bo_str = bad_off.AddConstTableBytes("bo.str", raw, bo_dom);
  (void)bad_off.AddConstSlice("bo.sl", bo_str,
                              static_cast<uint32_t>(raw.size()),
                              static_cast<uint32_t>(kText.size()), pfx, bo_dom);
  bad_off.Return(bad_off.ConstNullPtr());
  EXPECT_FALSE(VerifyLambSsa(std::move(bad_off).Finish()).ok());

  LambSsaBuilder bad_len("bad_len", SsaType::Ptr());
  const uint8_t bl_dom = bad_len.AddAliasDomain("in", /*readonly=*/true);
  const uint32_t bl_str = bad_len.AddConstTableBytes("bl.str", raw, bl_dom);
  (void)bad_len.AddConstSlice("bl.sl", bl_str, sizeof(int64_t),
                              static_cast<uint32_t>(kText.size() + 1U), pfx,
                              bl_dom);
  bad_len.Return(bad_len.ConstNullPtr());
  EXPECT_FALSE(VerifyLambSsa(std::move(bad_len).Finish()).ok());

  LambSsaBuilder unhoisted_h("uh", SsaType::Ptr());
  const uint8_t uh_dom = unhoisted_h.AddAliasDomain("in", /*readonly=*/true);
  const uint32_t uh_sl = unhoisted_h.AddConstSlice(
      "uh.sl", 0U, sizeof(int64_t), static_cast<uint32_t>(kText.size()), pfx,
      uh_dom);
  unhoisted_h.Return(unhoisted_h.ConstTablePtr(uh_sl, uh_dom));
  LambSsaBuilder unhoisted_p("up", SsaType::Ptr());
  const uint8_t up_dom = unhoisted_p.AddAliasDomain("in", /*readonly=*/true);
  (void)unhoisted_p.AddConstTableBytes("up.str", raw, up_dom);
  unhoisted_p.Program().helpers.push_back(std::move(unhoisted_h).Finish());
  unhoisted_p.Program().helpers[0].is_internal = true;
  unhoisted_p.Return(unhoisted_p.CallInternal(0U, {}, SsaType::Ptr(up_dom)));
  EXPECT_FALSE(VerifyLambSsa(std::move(unhoisted_p).Finish()).ok());

  // Cross-domain Select clears alias_set; same-domain Select preserves it.
  LambSsaBuilder sel_b("sel_alias", SsaType::Ptr());
  const uint8_t sa_in = sel_b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t sa_ar = sel_b.AddAliasDomain("arena", /*readonly=*/false);
  const SsaValueId sc =
      sel_b.AddParam(SsaParam{.name = "c", .type = SsaType::Bool()});
  const SsaValueId p_in =
      sel_b.AddParam(SsaParam{.name = "pi", .type = SsaType::Ptr(sa_in)});
  const SsaValueId p_in2 =
      sel_b.AddParam(SsaParam{.name = "pi2", .type = SsaType::Ptr(sa_in)});
  const SsaValueId p_ar =
      sel_b.AddParam(SsaParam{.name = "pa", .type = SsaType::Ptr(sa_ar)});
  const SsaValueId same_sel = sel_b.Select(sc, p_in, p_in2);
  const SsaValueId mix_sel = sel_b.Select(sc, p_in, p_ar);
  EXPECT_EQ(sel_b.Program().insts[same_sel].type.alias_set, sa_in);
  EXPECT_EQ(sel_b.Program().insts[mix_sel].type.alias_set, 0U);
  sel_b.Return(mix_sel);
  EXPECT_TRUE(VerifyLambSsa(std::move(sel_b).Finish()).ok());
}

TEST(LambSsaTest, L8aCallerSuppliedScratchArenaZeroAllocaFailClosedAndParity) {
  auto make_gather = [](std::string name, uint32_t cap, bool use_arena,
                        bool pass_ro_alias = false,
                        bool pass_mismatch_alias = false,
                        bool set_bad_base = false, bool meta_no_base = false,
                        bool dup_base_gvn = false, bool add_unswitch = false) {
    LambSsaBuilder b(std::move(name), SsaType::I64(), "l8a");
    const uint8_t a_idx = b.AddAliasDomain("idx", /*readonly=*/true);
    const uint8_t a_tbl = b.AddAliasDomain("tbl", /*readonly=*/true);
    const uint8_t a_scr = b.AddAliasDomain("scr", /*readonly=*/false);
    const uint8_t a_other = b.AddAliasDomain("other", /*readonly=*/false);
    const SsaValueId p_idx = b.AddParam(SsaParam{.name = "idx",
                                                 .type = SsaType::Ptr(a_idx),
                                                 .noalias = true,
                                                 .readonly = true});
    const SsaValueId p_tbl = b.AddParam(SsaParam{.name = "tbl",
                                                 .type = SsaType::Ptr(a_tbl),
                                                 .noalias = true,
                                                 .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId p_scr = b.AddParam(
        SsaParam{.name = "scr", .type = SsaType::Ptr(a_scr), .noalias = true});
    const SsaValueId p_flag =
        b.AddParam(SsaParam{.name = "flag", .type = SsaType::Bool()});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId base_dup =
        dup_base_gvn ? b.Gep(p_scr, z, 1) : kInvalidSsaValue;
    const SsaValueId base_use = dup_base_gvn ? base_dup : p_scr;

    auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "l8a_lp", z, p_n,
                          std::array{z}, 1);
    const SsaValueId k = b.LoadAt(p_idx, lp.iv, SsaType::I64());
    const SsaValueId h = b.HashInt64(k);
    const SsaValueId slot = b.And(h, b.ConstI64(1023));
    const SsaValueId val = b.LoadAt(p_tbl, slot, SsaType::I64());
    SsaValueId add_v = val;
    if (add_unswitch) {
      auto ih = b.BeginIf("l8a_sw", p_flag, std::array{SsaType::I64()});
      b.BeginElse(ih, std::array{b.Add(val, b.ConstI64(1))});
      add_v = b.EndIf(ih, std::array{val})[0];
    }
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], add_v)});
    b.Return(out[0]);
    if (use_arena) {
      auto& reg = b.Program().regions[lp.region];
      reg.amac_scratch_base = set_bad_base ? p_n : base_use;
      reg.amac_scratch_capacity = cap;
      reg.amac_scratch_alias =
          pass_ro_alias ? a_tbl : (pass_mismatch_alias ? a_other : a_scr);
    } else if (meta_no_base) {
      auto& reg = b.Program().regions[lp.region];
      reg.amac_scratch_capacity = cap;
    }
    return std::move(b).Finish();
  };

  EXPECT_FALSE(VerifyLambSsa(make_gather("ro", 4096U, true, true)).ok());
  EXPECT_FALSE(VerifyLambSsa(make_gather("mm", 4096U, true, false, true)).ok());
  EXPECT_FALSE(
      VerifyLambSsa(make_gather("nb", 4096U, true, false, false, true)).ok());
  EXPECT_FALSE(VerifyLambSsa(make_gather("no_base", 64U, false, false, false,
                                         false, true))
                   .ok());

#ifdef TINYLAMB_HAS_LLVM
  auto make_chain = [](std::string name, uint32_t cap, bool use_arena) {
    LambSsaBuilder b(std::move(name), SsaType::I64(), "l8a_c");
    const uint8_t a_head = b.AddAliasDomain("head", /*readonly=*/true);
    const uint8_t a_nkey = b.AddAliasDomain("nkey", /*readonly=*/true);
    const uint8_t a_nnext = b.AddAliasDomain("nnext", /*readonly=*/true);
    const uint8_t a_scr = b.AddAliasDomain("scr", /*readonly=*/false);
    const SsaValueId p_head = b.AddParam(SsaParam{.name = "head",
                                                  .type = SsaType::Ptr(a_head),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nkey = b.AddParam(SsaParam{.name = "nkey",
                                                  .type = SsaType::Ptr(a_nkey),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nnext =
        b.AddParam(SsaParam{.name = "nnext",
                            .type = SsaType::Ptr(a_nnext),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId p_scr = b.AddParam(
        SsaParam{.name = "scr", .type = SsaType::Ptr(a_scr), .noalias = true});
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId z32 = b.ConstI(SsaType::U32(), 0);
    const SsaValueId end32 = b.ConstI(SsaType::U32(), UINT32_MAX);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "ch", z, p_n, std::array{z}, 1);
    const SsaValueId head32 = b.LoadAt(p_head, lp.iv, SsaType::U32());
    auto wh = b.BeginWhile("cw", std::array{head32});
    const SsaValueId cur32 = wh.carried[0];
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur32, end32);
    const SsaValueId safe64 =
        b.ZExt(b.Select(is_end, z32, cur32), SsaType::I64());
    const SsaValueId ckey = b.LoadAt(p_nkey, safe64, SsaType::I64());
    b.SetInstLocality(ckey, SsaMemLocality::kChained);
    const SsaValueId is_hit = b.ICmp(SsaCmpPred::kEq, ckey, lp.iv);
    b.BreakIf(b.Or(is_end, is_hit), std::array{cur32});
    const SsaValueId nxt32 = b.LoadAt(p_nnext, safe64, SsaType::U32());
    const auto wo = b.EndLoop(wh, std::array{nxt32});
    const auto out = b.EndLoop(
        lp, std::array{b.Add(lp.carried[0], b.ZExt(wo[0], SsaType::I64()))});
    b.Return(out[0]);
    if (use_arena) {
      auto& reg = b.Program().regions[lp.region];
      reg.amac_scratch_base = p_scr;
      reg.amac_scratch_capacity = cap;
      reg.amac_scratch_alias = a_scr;
    }
    return std::move(b).Finish();
  };
#endif

  LambSsaOptOptions opts;
  opts.target_vec_lanes_64 = 4;
  opts.allow_stack_scratch = false;
  opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;

  // Fail closed on insufficient capacity (leaves IR unmutated).
  LambSsaProgram small_p = make_gather("l8a_small", 64U, true);
  const auto small_before = small_p.insts.size();
  const auto small_st = OptimizeLambSsa(small_p, opts);
  ASSERT_TRUE(small_st.HasValue()) << small_st.GetStatus().GetMessage();
  EXPECT_EQ(small_st.Value().amac_loops_lowered, 0U);
  for (const auto& r : small_p.regions) {
    EXPECT_NE(r.kind, SsaRegionKind::kLoopStateMachine);
  }
  for (const auto& in : small_p.insts) {
    EXPECT_NE(in.op, SsaOp::kAllocaScratch);
  }
  EXPECT_EQ(small_p.insts.size(), small_before);

  // Sufficient arena emits 0 kAllocaScratch and non-overlapping 64B-aligned
  // kGep slices, including across GVN-remapped base and unswitch clones.
  LambSsaProgram ok_p = make_gather("l8a_ok", 4096U, true, false, false, false,
                                    false, true, true);
  const auto ok_st = OptimizeLambSsa(ok_p, opts);
  ASSERT_TRUE(ok_st.HasValue()) << ok_st.GetStatus().GetMessage();
  EXPECT_GE(ok_st.Value().amac_loops_lowered, 1U);
  size_t gep_count = 0;
  std::vector<int64_t> slice_offs;
  for (const auto& reg : ok_p.regions) {
    for (const SsaInstId id : reg.insts) {
      const auto& in = ok_p.insts[id];
      EXPECT_NE(in.op, SsaOp::kAllocaScratch);
      if (in.op == SsaOp::kGep && in.imm == 1 &&
          in.type.kind == SsaScalarKind::kPtr) {
        // Skip the caller's own `base_dup = Gep(p_scr, 0, 1)` setup node.
        const SsaValueId base_id = ok_p.Operand(id, 0U);
        if (ok_p.insts[base_id].op == SsaOp::kArg) continue;
        const SsaValueId off_id = ok_p.Operand(id, 1U);
        if (ok_p.insts[off_id].op == SsaOp::kConstInt) {
          const int64_t off = ok_p.insts[off_id].imm;
          EXPECT_EQ(off % 64, 0);
          EXPECT_LT(off, 4096);
          slice_offs.push_back(off);
          ++gep_count;
        }
      }
    }
  }
  EXPECT_GE(gep_count, 2U);
  std::ranges::sort(slice_offs);
  for (size_t i = 1; i < slice_offs.size(); ++i) {
    EXPECT_GE(slice_offs[i] - slice_offs[i - 1], 64)
        << "i=" << i << " prev=" << slice_offs[i - 1]
        << " cur=" << slice_offs[i] << "\n"
        << ExplainLambSsa(ok_p);
  }

  // JIT parity vs stack-allocated AMAC ring and Tier D (counted + while-chain).
#ifdef TINYLAMB_HAS_LLVM
  SsaIrDumpCapture cap;
  using GatherFn =
      int64_t (*)(const int64_t*, const int64_t*, int64_t, uint8_t*, bool);
  using ChainFn = int64_t (*)(const uint32_t*, const int64_t*, const uint32_t*,
                              int64_t, uint8_t*);

  LambSsaOptOptions stack_opts = opts;
  stack_opts.allow_stack_scratch = true;
  stack_opts.enable_micro_buffer = false;
  LambSsaOptOptions stack_amac_opts = opts;
  stack_amac_opts.allow_stack_scratch = true;

  auto g_arena_mod = CompileLambSsaModule(make_gather("l8a_g_ar", 4096U, true),
                                          jit_detail::JitCompileTier::kTierA,
                                          "l8a_g_ar", opts);
  auto g_stack_mod = CompileLambSsaModule(make_gather("l8a_g_st", 0U, false),
                                          jit_detail::JitCompileTier::kTierA,
                                          "l8a_g_st", stack_amac_opts);
  auto g_d_mod = CompileLambSsaModule(make_gather("l8a_g_d", 0U, false),
                                      jit_detail::JitCompileTier::kTierD,
                                      "l8a_g_d", stack_opts);
  ASSERT_TRUE(g_arena_mod.Valid());
  ASSERT_TRUE(g_stack_mod.Valid());
  ASSERT_TRUE(g_d_mod.Valid());
  const std::string g_ll = cap.ReadSingleLl("l8a_g_ar");
  EXPECT_EQ(g_ll.find(" alloca "), std::string::npos);
  EXPECT_NE(g_ll.find("!\"tinylamb.l25.amac\""), std::string::npos);

  auto c_arena_mod = CompileLambSsaModule(make_chain("l8a_c_ar", 4096U, true),
                                          jit_detail::JitCompileTier::kTierA,
                                          "l8a_c_ar", opts);
  auto c_stack_mod = CompileLambSsaModule(make_chain("l8a_c_st", 0U, false),
                                          jit_detail::JitCompileTier::kTierA,
                                          "l8a_c_st", stack_amac_opts);
  auto c_d_mod = CompileLambSsaModule(make_chain("l8a_c_d", 0U, false),
                                      jit_detail::JitCompileTier::kTierD,
                                      "l8a_c_d", stack_opts);
  ASSERT_TRUE(c_arena_mod.Valid());
  ASSERT_TRUE(c_stack_mod.Valid());
  ASSERT_TRUE(c_d_mod.Valid());
  const std::string c_ll = cap.ReadSingleLl("l8a_c_ar");
  EXPECT_EQ(c_ll.find(" alloca "), std::string::npos);
  EXPECT_NE(c_ll.find("!\"tinylamb.l25.amac\""), std::string::npos);

  std::vector<int64_t> idx(200), tbl(1024);
  for (size_t i = 0; i < idx.size(); ++i)
    idx[i] = static_cast<int64_t>(i * 7 + 3);
  for (size_t i = 0; i < tbl.size(); ++i)
    tbl[i] = static_cast<int64_t>(i * 13 - 5);
  alignas(64) std::array<uint8_t, 4096> scratch{};
  auto gf_ar = reinterpret_cast<GatherFn>(g_arena_mod.Address("l8a_g_ar"));
  auto gf_st = reinterpret_cast<GatherFn>(g_stack_mod.Address("l8a_g_st"));
  auto gf_d = reinterpret_cast<GatherFn>(g_d_mod.Address("l8a_g_d"));
  const int64_t want_g =
      gf_d(idx.data(), tbl.data(), static_cast<int64_t>(idx.size()),
           scratch.data(), false);
  EXPECT_EQ(gf_ar(idx.data(), tbl.data(), static_cast<int64_t>(idx.size()),
                  scratch.data(), false),
            want_g);
  EXPECT_EQ(gf_st(idx.data(), tbl.data(), static_cast<int64_t>(idx.size()),
                  scratch.data(), false),
            want_g);

  constexpr int64_t kChainN = 64;
  std::vector<uint32_t> heads(kChainN, UINT32_MAX);
  std::vector<int64_t> nkeys;
  std::vector<uint32_t> nnext;
  for (int64_t i = 0; i < kChainN; ++i) {
    uint32_t prev = UINT32_MAX;
    const int64_t len = (i % 5 == 0) ? 0 : (i % 4) + 1;
    for (int64_t step = 0; step < len; ++step) {
      const auto id = static_cast<uint32_t>(nkeys.size());
      nkeys.push_back(step + 1 == len ? i : i + 1000 + step);
      nnext.push_back(prev);
      prev = id;
    }
    heads[static_cast<size_t>(i)] = prev;
  }
  scratch.fill(0xAA);
  auto cf_ar = reinterpret_cast<ChainFn>(c_arena_mod.Address("l8a_c_ar"));
  auto cf_st = reinterpret_cast<ChainFn>(c_stack_mod.Address("l8a_c_st"));
  auto cf_d = reinterpret_cast<ChainFn>(c_d_mod.Address("l8a_c_d"));
  const int64_t want_c =
      cf_d(heads.data(), nkeys.data(), nnext.data(), kChainN, scratch.data());
  EXPECT_EQ(
      cf_ar(heads.data(), nkeys.data(), nnext.data(), kChainN, scratch.data()),
      want_c);
  EXPECT_EQ(
      cf_st(heads.data(), nkeys.data(), nnext.data(), kChainN, scratch.data()),
      want_c);
#endif
}

TEST(LambSsaTest, L25WhileChainWithPureIfGuardAndL8aScratch) {
  auto make_guarded_chain = [&](const char* name) {
    LambSsaBuilder b(name, SsaType::I64(), "l25_if_chain");
    const uint8_t a_heads = b.AddAliasDomain("heads", /*readonly=*/true);
    const uint8_t a_salt = b.AddAliasDomain("salt", /*readonly=*/true);
    const uint8_t a_next = b.AddAliasDomain("next", /*readonly=*/true);
    const uint8_t a_scr = b.AddAliasDomain("scr", /*readonly=*/false);

    const SsaValueId p_heads =
        b.AddParam(SsaParam{.name = "heads",
                            .type = SsaType::Ptr(a_heads),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_salt = b.AddParam(SsaParam{.name = "salt",
                                                  .type = SsaType::Ptr(a_salt),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_next = b.AddParam(SsaParam{.name = "next",
                                                  .type = SsaType::Ptr(a_next),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const SsaValueId p_ws =
        b.AddParam(SsaParam{.name = "ws", .type = SsaType::I64()});
    const SsaValueId p_scr = b.AddParam(
        SsaParam{.name = "scr", .type = SsaType::Ptr(a_scr), .noalias = true});

    const SsaValueId z = b.ConstI64(0);
    const SsaValueId c_nil = b.ConstI(SsaType::U32(), -1);
    const SsaValueId c_want = b.ConstI(SsaType::U16(), 7);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "gc", z, p_n, std::array{z}, 1);
    const SsaValueId head = b.LoadAt(p_heads, lp.iv, SsaType::U32(), 4);
    auto wl = b.BeginWhile("gc.ch", std::array{head});
    const SsaValueId cur = wl.carried[0];
    const SsaValueId is_nil = b.ICmp(SsaCmpPred::kEq, cur, c_nil);
    auto ih =
        b.BeginIf("gc.nn", is_nil, std::array{SsaType::Bool(), SsaType::U32()});
    b.BeginElse(ih, std::array{b.ConstBool(true), c_nil});
    const SsaValueId cur64 = b.ZExt(cur, SsaType::I64());
    const SsaValueId s = b.LoadAt(p_salt, cur64, SsaType::U16(), 2);
    const SsaValueId hit = b.ICmp(SsaCmpPred::kEq, s, c_want);
    const SsaValueId nxt = b.LoadAt(p_next, cur64, SsaType::U32(), 4);
    const auto step = b.EndIf(ih, std::array{hit, nxt});
    b.BreakIf(step[0], std::array{cur});
    const auto res = b.EndLoop(wl, std::array{step[1]});
    const SsaValueId found =
        b.Select(b.ICmp(SsaCmpPred::kNe, res[0], c_nil), b.ConstI64(1), z);
    const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], found)});
    auto& reg = b.Program().regions[lp.region];
    reg.working_set_bytes_val = p_ws;
    reg.l3_per_core_bytes = kDefaultL3PerCoreBytes;
    reg.amac_scratch_base = p_scr;
    reg.amac_scratch_capacity = 2048U;
    reg.amac_scratch_alias = a_scr;
    b.Return(out[0]);
    return std::move(b).Finish();
  };

  LambSsaOptOptions opts;
  opts.allow_stack_scratch = false;
  LambSsaProgram prog = make_guarded_chain("gc_opt");
  const auto st = OptimizeLambSsa(prog, opts);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().amac_loops_lowered, 1U);
  EXPECT_GE(st.Value().regime_dispatches_inserted, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());
  for (const auto& in : prog.insts) {
    EXPECT_NE(in.op, SsaOp::kAllocaScratch);
  }

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";
  SsaIrDumpCapture cap;
  using Fn = int64_t (*)(const uint32_t*, const uint16_t*, const uint32_t*,
                         int64_t, int64_t, uint8_t*);
  LambSsaOptOptions d_opts;
  d_opts.enable_micro_buffer = false;
  d_opts.allow_stack_scratch = false;
  auto a_mod =
      CompileLambSsaModule(make_guarded_chain("gc_a"),
                           jit_detail::JitCompileTier::kTierA, "gc_a", opts);
  auto d_mod =
      CompileLambSsaModule(make_guarded_chain("gc_d"),
                           jit_detail::JitCompileTier::kTierD, "gc_d", d_opts);
  ASSERT_TRUE(a_mod.Valid() && d_mod.Valid());
  const std::string ll = cap.ReadSingleLl("gc_a");
  EXPECT_NE(ll.find("!\"tinylamb.l25.amac\""), std::string::npos);
  EXPECT_EQ(ll.find(" alloca "), std::string::npos);

  alignas(64) std::array<uint8_t, 2048> scratch{};
  auto fa = reinterpret_cast<Fn>(a_mod.Address("gc_a"));
  auto fd = reinterpret_cast<Fn>(d_mod.Address("gc_d"));

  // Empty table with null salt/next must not dereference.
  const std::vector<uint32_t> empty_heads(32, UINT32_MAX);
  const int64_t big_ws = static_cast<int64_t>(kDefaultL3PerCoreBytes * 2U);
  EXPECT_EQ(
      fa(empty_heads.data(), nullptr, nullptr, 32, big_ws, scratch.data()), 0);
  EXPECT_EQ(fa(empty_heads.data(), nullptr, nullptr, 32, 1024, scratch.data()),
            0);

  std::vector<uint32_t> heads(64, UINT32_MAX), next;
  std::vector<uint16_t> salt;
  for (size_t i = 0; i < heads.size(); ++i) {
    uint32_t prev = UINT32_MAX;
    const size_t len = (i % 5 == 0) ? 0 : (i % 4) + 1;
    for (size_t s = 0; s < len; ++s) {
      const auto id = static_cast<uint32_t>(salt.size());
      salt.push_back((s == 0 && (i % 2 == 0)) ? uint16_t{7} : uint16_t{3});
      next.push_back(prev);
      prev = id;
    }
    heads[i] = prev;
  }
  const int64_t want =
      fd(heads.data(), salt.data(), next.data(), 64, big_ws, scratch.data());
  EXPECT_EQ(
      fa(heads.data(), salt.data(), next.data(), 64, big_ws, scratch.data()),
      want);
  EXPECT_EQ(
      fa(heads.data(), salt.data(), next.data(), 64, 1024, scratch.data()),
      want);
}

// L29 parity fixture: `for row { key = keys[row]; head = heads[row];
// [S0 error if key < 0]; while (cur) {...}; [S2 error if row >= out_cap];
// out[row] = res; cnt += res != miss }`. `count_all` walks the whole chain and
// counts duplicate (1:N) matches; otherwise the chain stops at the first hit.
struct GpChainSpec {
  bool count_all{false};
  bool with_err{false};
};

LambSsaProgram MakeGpChainProgram(const std::string& name, GpChainSpec spec,
                                  uint32_t scratch_cap) {
  LambSsaBuilder b(name, SsaType::I64(), "l29_gp");
  const uint8_t a_keys = b.AddAliasDomain("keys", /*readonly=*/true);
  const uint8_t a_heads = b.AddAliasDomain("heads", /*readonly=*/true);
  const uint8_t a_nkey = b.AddAliasDomain("nkey", /*readonly=*/true);
  const uint8_t a_nnext = b.AddAliasDomain("nnext", /*readonly=*/true);
  const uint8_t a_out = b.AddAliasDomain("out", /*readonly=*/false);
  const SsaValueId p_keys = b.AddParam(SsaParam{.name = "keys",
                                                .type = SsaType::Ptr(a_keys),
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_heads = b.AddParam(SsaParam{.name = "heads",
                                                 .type = SsaType::Ptr(a_heads),
                                                 .noalias = true,
                                                 .readonly = true});
  const SsaValueId p_nkey = b.AddParam(SsaParam{.name = "nkey",
                                                .type = SsaType::Ptr(a_nkey),
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_nnext = b.AddParam(SsaParam{.name = "nnext",
                                                 .type = SsaType::Ptr(a_nnext),
                                                 .noalias = true,
                                                 .readonly = true});
  const SsaValueId p_out = b.AddParam(
      SsaParam{.name = "out", .type = SsaType::Ptr(a_out), .noalias = true});
  const SsaValueId p_n =
      b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
  const SsaValueId p_cap =
      b.AddParam(SsaParam{.name = "out_cap", .type = SsaType::I64()});
  const GpScratch gp_scr = AddGpScratchParam(b);

  const SsaValueId z = b.ConstI64(0);
  const SsaValueId z32 = b.ConstI(SsaType::U32(), 0);
  const SsaValueId one32 = b.ConstI(SsaType::U32(), 1);
  const SsaValueId end32 = b.ConstI(SsaType::U32(), UINT32_MAX);
  auto lp =
      b.BeginLoop(SsaRegionKind::kLoopVec, "gpc", z, p_n, std::array{z}, 1);
  const SsaValueId key = b.LoadAt(p_keys, lp.iv, SsaType::I64());
  const SsaValueId head = b.LoadAt(p_heads, lp.iv, SsaType::U32());
  if (spec.with_err) {
    (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
                 std::array{b.ICmp(SsaCmpPred::kSLt, key, z),
                            b.Sub(b.ConstI64(-1000), lp.iv)},
                 0, static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
  }
  SsaValueId res = kInvalidSsaValue;
  SsaValueId keep = kInvalidSsaValue;
  if (spec.count_all) {
    auto wh = b.BeginWhile("gpc.w", std::array{head, z32});
    const SsaValueId cur = wh.carried[0];
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur, end32);
    const SsaValueId safe = b.ZExt(b.Select(is_end, z32, cur), SsaType::I64());
    const SsaValueId ck = b.LoadAt(p_nkey, safe, SsaType::I64());
    b.SetInstLocality(ck, SsaMemLocality::kChained);
    b.BreakIf(is_end, std::array{cur, wh.carried[1]});
    const SsaValueId hit = b.ICmp(SsaCmpPred::kEq, ck, key);
    const SsaValueId m2 =
        b.Add(wh.carried[1], b.Select(hit, one32, z32), SsaCheckMode::kWrap);
    const SsaValueId nxt = b.LoadAt(p_nnext, safe, SsaType::U32());
    const auto wo = b.EndLoop(wh, std::array{nxt, m2});
    res = wo[1];
    keep = b.ICmp(SsaCmpPred::kNe, res, z32);
  } else {
    auto wh = b.BeginWhile("gpc.w", std::array{head});
    const SsaValueId cur = wh.carried[0];
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur, end32);
    const SsaValueId safe = b.ZExt(b.Select(is_end, z32, cur), SsaType::I64());
    const SsaValueId ck = b.LoadAt(p_nkey, safe, SsaType::I64());
    b.SetInstLocality(ck, SsaMemLocality::kChained);
    b.BreakIf(b.Or(is_end, b.ICmp(SsaCmpPred::kEq, ck, key)), std::array{cur});
    const SsaValueId nxt = b.LoadAt(p_nnext, safe, SsaType::U32());
    res = b.EndLoop(wh, std::array{nxt})[0];
    keep = b.ICmp(SsaCmpPred::kNe, res, end32);
  }
  if (spec.with_err) {
    (void)b.Emit(SsaOp::kErrorBarrier, SsaType::Void(),
                 std::array{b.ICmp(SsaCmpPred::kSGe, lp.iv, p_cap),
                            b.Sub(b.ConstI64(-5000), lp.iv)},
                 0, static_cast<uint32_t>(StageProgram::BarrierMode::kPerLane));
  }
  b.StoreAt(p_out, lp.iv, res);
  const SsaValueId inc = b.Select(keep, b.ConstI64(1), z);
  const auto out = b.EndLoop(lp, std::array{b.Add(lp.carried[0], inc)});
  b.Return(out[0]);
  if (scratch_cap > 0U) AttachGpScratch(b, lp.region, gp_scr, scratch_cap);
  return std::move(b).Finish();
}

// Per-row private chains with lengths cycling through {0, 1, 2, 17, 100}.
// Rows with `i % 4 == 0` miss; others match at hop 2 (and every third hop
// after it, giving 1:N duplicates) or at the last hop of short chains.
struct GpChainData {
  std::vector<int64_t> keys;
  std::vector<uint32_t> heads;
  std::vector<int64_t> nkey{0};
  std::vector<uint32_t> nnext{UINT32_MAX};
};

GpChainData MakeGpChainData(size_t n, bool all_empty) {
  static constexpr std::array<size_t, 5> kLens{0, 1, 2, 17, 100};
  GpChainData d;
  d.keys.resize(n);
  d.heads.assign(n, UINT32_MAX);
  for (size_t i = 0; i < n; ++i) {
    const auto key = static_cast<int64_t>(10 * i + 1);
    d.keys[i] = key;
    if (all_empty) continue;
    const size_t len = kLens[(i * 7 + 3) % kLens.size()];
    uint32_t next = UINT32_MAX;
    for (size_t s = len; s-- > 0;) {
      const bool match = i % 4 != 0 && (s % 3 == 2 || s + 1 == len);
      d.nkey.push_back(match ? key : key + 5);
      d.nnext.push_back(next);
      next = static_cast<uint32_t>(d.nkey.size() - 1U);
    }
    d.heads[i] = next;
  }
  return d;
}

// Serial reference of `MakeGpChainProgram` (stops at the first raised error,
// leaving later `out[]` slots untouched).
int64_t RunGpChainReference(const GpChainData& d, GpChainSpec spec,
                            int64_t out_cap, std::vector<uint32_t>* out) {
  int64_t cnt = 0;
  for (size_t i = 0; i < d.keys.size(); ++i) {
    const int64_t key = d.keys[i];
    if (spec.with_err && key < 0) return -1000 - static_cast<int64_t>(i);
    uint32_t res = 0;
    uint32_t cur = d.heads[i];
    if (spec.count_all) {
      for (; cur != UINT32_MAX; cur = d.nnext[cur]) {
        res += d.nkey[cur] == key ? 1U : 0U;
      }
    } else {
      while (cur != UINT32_MAX && d.nkey[cur] != key) cur = d.nnext[cur];
      res = cur;
    }
    if (spec.with_err && static_cast<int64_t>(i) >= out_cap) {
      return -5000 - static_cast<int64_t>(i);
    }
    (*out)[i] = res;
    cnt += (spec.count_all ? res != 0U : res != UINT32_MAX) ? 1 : 0;
  }
  return cnt;
}

struct GpLoweredShape {
  uint32_t group{0};
  bool has_all_stages{false};
  bool has_old_ring{false};
  bool has_alloca{false};
  size_t s1_prefetches{0};    // First-hop prefetches per Stage 1 row.
  size_t hop_prefetches{0};   // Unconditional Stage 2 prefetches (must be 0).
  size_t done_prefetches{0};  // Resolved-branch prefetches (must be 0).
  size_t next_prefetches{0};  // Unresolved-branch next-hop prefetches.
};

GpLoweredShape InspectGpLowering(const LambSsaProgram& prog) {
  GpLoweredShape s;
  size_t stages = 0;
  for (const auto& reg : prog.regions) {
    if (reg.kind == SsaRegionKind::kLoopStateMachine && reg.pre_lowered_ring) {
      s.group = reg.amac_ring_size;
    }
    for (const char* t :
         {".gp.grp", ".gp.s1", ".gp.walk", ".gp.hop", ".gp.done", ".gp.ret"}) {
      if (reg.tag.ends_with(t)) ++stages;
    }
    if (reg.tag.ends_with(".am.ring") || reg.tag.ends_with(".am.fill")) {
      s.has_old_ring = true;
    }
    const std::string& owner_tag =
        (reg.tag.ends_with(".am.pf") && reg.parent != kInvalidSsaRegion)
            ? prog.regions[reg.parent].tag
            : reg.tag;
    const bool is_s1 = owner_tag.ends_with(".gp.s1");
    const bool is_hop = owner_tag.ends_with(".gp.hop");
    const bool is_done = owner_tag.ends_with(".gp.done");
    const bool is_next = owner_tag.ends_with(".gp.next");
    for (const SsaInstId id : reg.insts) {
      if (prog.insts[id].op != SsaOp::kPrefetch) continue;
      if (is_s1) ++s.s1_prefetches;
      if (is_hop) ++s.hop_prefetches;
      if (is_done) ++s.done_prefetches;
      if (is_next) ++s.next_prefetches;
    }
  }
  s.has_all_stages = stages >= 6U;
  for (const auto& in : prog.insts) {
    if (in.op == SsaOp::kAllocaScratch) s.has_alloca = true;
  }
  return s;
}

TEST(LambSsaTest, L29GroupPrefetchSlotLayoutAndScratchBoundary) {
  LambSsaOptOptions opts;
  opts.allow_stack_scratch = true;
  opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  struct Case {
    GpChainSpec spec;
    uint32_t cap;
    uint32_t want_group;  // 0 = fails closed (no lowering).
  };
  // First-hit slot = {key i64, head u32, cur u32} = 16 B: `G = 64` needs
  // 64 * 16 + 64 (64B-aligned `act[64]`) = 1088 B and `G = 8` needs
  // 8 * 16 + 8 = 136 B. Count-all adds `m u32` (24 B); errors add
  // `{err u8, bail i64}` (32 B).
  const std::array<Case, 9> cases{{
      {{}, 2048U, 64U},
      {{}, 1088U, 64U},
      {{}, 1087U, 32U},
      {{}, 136U, 8U},
      {{}, 135U, 0U},
      {{}, 0U, 0U},  // No caller arena: never falls back to stack allocas.
      {{.count_all = true}, 2048U, 64U},
      {{.with_err = true}, 2048U, 32U},
      {{.count_all = true, .with_err = true}, 2048U, 32U},
  }};
  for (const Case& c : cases) {
    LambSsaProgram prog = MakeGpChainProgram("l29_layout", c.spec, c.cap);
    LambSsaProgram serial = prog;
    LambSsaOptOptions serial_opts = opts;
    serial_opts.enable_micro_buffer = false;
    ASSERT_TRUE(OptimizeLambSsa(serial, serial_opts).HasValue());

    const auto st = OptimizeLambSsa(prog, opts);

    ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
    EXPECT_TRUE(VerifyLambSsa(prog).ok());
    const GpLoweredShape shape = InspectGpLowering(prog);
    EXPECT_FALSE(shape.has_alloca) << "cap=" << c.cap;
    EXPECT_FALSE(shape.has_old_ring) << "cap=" << c.cap;
    if (c.want_group == 0U) {
      EXPECT_EQ(st.Value().amac_loops_lowered, 0U) << "cap=" << c.cap;
      EXPECT_EQ(shape.group, 0U) << "cap=" << c.cap;
      EXPECT_EQ(prog.insts.size(), serial.insts.size()) << "cap=" << c.cap;
      EXPECT_EQ(prog.regions.size(), serial.regions.size()) << "cap=" << c.cap;
    } else {
      EXPECT_EQ(st.Value().amac_loops_lowered, 1U) << "cap=" << c.cap;
      EXPECT_EQ(shape.group, c.want_group) << "cap=" << c.cap;
      EXPECT_TRUE(shape.has_all_stages) << ExplainLambSsa(prog);
      // SoA `nkey[]` + `nnext[]`: one prefetch per array for unresolved hops.
      EXPECT_EQ(shape.s1_prefetches, 2U) << "cap=" << c.cap;
      EXPECT_EQ(shape.hop_prefetches, 0U) << "cap=" << c.cap;
      EXPECT_EQ(shape.done_prefetches, 0U) << "cap=" << c.cap;
      EXPECT_EQ(shape.next_prefetches, 2U) << "cap=" << c.cap;
    }
  }
}

TEST(LambSsaTest, L29GroupPrefetchParityAcrossGroupBoundariesAndChains) {
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";
  using Fn =
      int64_t (*)(const int64_t*, const uint32_t*, const int64_t*,
                  const uint32_t*, uint32_t*, int64_t, int64_t, uint8_t*);
  LambSsaOptOptions gp_opts;
  gp_opts.allow_stack_scratch = false;
  gp_opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  LambSsaOptOptions ref_opts;
  ref_opts.enable_micro_buffer = false;  // Un-lowered serial reference.
  ref_opts.allow_stack_scratch = false;

  SsaIrDumpCapture cap;
  alignas(64) std::array<uint8_t, 2048> scratch{};
  for (const GpChainSpec spec : {GpChainSpec{}, GpChainSpec{.count_all = true},
                                 GpChainSpec{.with_err = true}}) {
    // Minimal arena for `G = 8`: 8 slots of {16, 24, 32} B + `act[8]`.
    const uint32_t stride = spec.with_err ? 32U : (spec.count_all ? 24U : 16U);
    for (const uint32_t scratch_cap : {2048U, 8U * stride + 8U}) {
      const std::string tag =
          std::string("l29_par_") + (spec.count_all ? "cnt" : "hit") +
          (spec.with_err ? "_err" : "") + "_" + std::to_string(scratch_cap);
      LambSsaProgram gp_prog = MakeGpChainProgram(tag, spec, scratch_cap);
      LambSsaProgram probe = gp_prog;
      const auto st = OptimizeLambSsa(probe, gp_opts);
      ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
      ASSERT_EQ(st.Value().amac_loops_lowered, 1U) << tag;
      const uint32_t G = InspectGpLowering(probe).group;
      EXPECT_EQ(G, scratch_cap == 2048U ? (spec.with_err ? 32U : 64U) : 8U)
          << tag;

      auto gp_mod = CompileLambSsaModule(
          gp_prog, jit_detail::JitCompileTier::kTierA, tag, gp_opts);
      const std::string ref_tag = "l29_ref" + tag.substr(7);
      auto ref_mod = CompileLambSsaModule(MakeGpChainProgram(ref_tag, spec, 0U),
                                          jit_detail::JitCompileTier::kTierA,
                                          ref_tag, ref_opts);
      ASSERT_TRUE(gp_mod.Valid() && ref_mod.Valid()) << tag;
      const std::string ll = cap.ReadSingleLl(tag);
      EXPECT_EQ(ll.find(" alloca "), std::string::npos) << tag;
      EXPECT_NE(ll.find("!\"tinylamb.l25.amac\""), std::string::npos) << tag;
      EXPECT_NE(ll.find("llvm.prefetch"), std::string::npos) << tag;
      auto gp_fn = reinterpret_cast<Fn>(gp_mod.Address(tag));
      auto ref_fn = reinterpret_cast<Fn>(ref_mod.Address(ref_tag));
      ASSERT_NE(gp_fn, nullptr);
      ASSERT_NE(ref_fn, nullptr);

      auto check = [&](const GpChainData& d, int64_t out_cap,
                       const std::string& what) {
        const auto n = static_cast<int64_t>(d.keys.size());
        std::vector<uint32_t> want(d.keys.size(), 0xDEADBEEFU);
        std::vector<uint32_t> got_gp = want;
        std::vector<uint32_t> got_ref = want;
        const int64_t want_ret = RunGpChainReference(d, spec, out_cap, &want);
        scratch.fill(0xA5);

        const int64_t gp_ret =
            gp_fn(d.keys.data(), d.heads.data(), d.nkey.data(), d.nnext.data(),
                  got_gp.data(), n, out_cap, scratch.data());
        const int64_t ref_ret =
            ref_fn(d.keys.data(), d.heads.data(), d.nkey.data(), d.nnext.data(),
                   got_ref.data(), n, out_cap, nullptr);

        EXPECT_EQ(gp_ret, want_ret) << tag << " " << what;
        EXPECT_EQ(ref_ret, want_ret) << tag << " " << what;
        EXPECT_EQ(got_gp, want) << tag << " " << what;
        EXPECT_EQ(got_ref, want) << tag << " " << what;
      };
      const std::array<size_t, 7> sizes{0U,     1U,          G - 1U, G,
                                        G + 1U, 2U * G + 7U, 1024U};
      for (const size_t n : sizes) {
        const auto ni = static_cast<int64_t>(n);
        check(MakeGpChainData(n, /*all_empty=*/false), ni + 1,
              "n=" + std::to_string(n));
        check(MakeGpChainData(n, /*all_empty=*/true), ni + 1,
              "empty n=" + std::to_string(n));
      }
      if (!spec.with_err) continue;
      const size_t n = 2U * G + 7U;
      const auto ni = static_cast<int64_t>(n);
      // S0 errors (deferred) and S2 errors (in place) must surface in row
      // order, including across group boundaries and in the tail group.
      for (const size_t e : {size_t{0}, size_t{G - 1U}, size_t{G}, n - 1U}) {
        GpChainData d = MakeGpChainData(n, false);
        d.keys[e] = -1;
        check(d, ni + 1, "s0_err=" + std::to_string(e));
        check(d, static_cast<int64_t>(e) + 1,
              "s0_err+cap=" + std::to_string(e));
        if (e > 0U) {
          check(d, static_cast<int64_t>(e) - 1,
                "cap_before_s0_err=" + std::to_string(e));
        }
      }
      for (const int64_t out_cap : {int64_t{0}, int64_t{G}, ni - 1}) {
        check(MakeGpChainData(n, false), out_cap,
              "s2_cap=" + std::to_string(out_cap));
      }
      GpChainData two = MakeGpChainData(n, false);
      two.keys[G + 3U] = -1;
      two.keys[G + 9U] = -1;
      check(two, ni + 1, "two_s0_errs");
    }
  }
}

// L29 on the exact `kFlatPairs` probe-loop shape (`jit_probe.cpp`): S0 loads
// the precomputed bucket from the hash micro-buffer (whose tail is the L8a
// arena), the chain is a single-break FlatAoS16 linear probe with wrap
// detection, and S2 compacts `(probe_row, head)` pairs through a `kIf` store.
LambSsaProgram MakeGpFlatPairsProgram(const std::string& name) {
  LambSsaBuilder b(name, SsaType::I64(), "l29_fp");
  const uint8_t a_keys = b.AddAliasDomain("keys", /*readonly=*/true);
  const uint8_t a_tbl = b.AddAliasDomain("tbl", /*readonly=*/true);
  const uint8_t a_mbuf = b.AddAliasDomain("mbuf", /*readonly=*/false);
  const uint8_t a_op = b.AddAliasDomain("op", /*readonly=*/false);
  const uint8_t a_ob = b.AddAliasDomain("ob", /*readonly=*/false);
  const SsaValueId p_keys = b.AddParam(SsaParam{.name = "keys",
                                                .type = SsaType::Ptr(a_keys),
                                                .noalias = true,
                                                .readonly = true});
  const SsaValueId p_tbl = b.AddParam(SsaParam{.name = "tbl",
                                               .type = SsaType::Ptr(a_tbl),
                                               .noalias = true,
                                               .readonly = true});
  const SsaValueId p_mbuf = b.AddParam(
      SsaParam{.name = "mbuf", .type = SsaType::Ptr(a_mbuf), .noalias = true});
  const SsaValueId p_op = b.AddParam(
      SsaParam{.name = "op", .type = SsaType::Ptr(a_op), .noalias = true});
  const SsaValueId p_ob = b.AddParam(
      SsaParam{.name = "ob", .type = SsaType::Ptr(a_ob), .noalias = true});
  const SsaValueId p_mask =
      b.AddParam(SsaParam{.name = "mask", .type = SsaType::I64()});
  const SsaValueId p_begin =
      b.AddParam(SsaParam{.name = "begin", .type = SsaType::I64()});
  const SsaValueId p_end =
      b.AddParam(SsaParam{.name = "end", .type = SsaType::I64()});
  const SsaValueId p_ws =
      b.AddParam(SsaParam{.name = "ws", .type = SsaType::I64()});

  const SsaValueId z = b.ConstI64(0);
  const SsaValueId one = b.ConstI64(1);
  const SsaValueId empty = b.ConstI64(-1);
  const SsaValueId amac_scr = b.Gep(p_mbuf, b.ConstI64(1024), 8);
  auto lp = b.BeginLoop(SsaRegionKind::kLoopVec, "fp", p_begin, p_end,
                        std::array{z}, 1);
  const SsaValueId ahead = b.Add(lp.iv, b.ConstI64(16));
  const SsaValueId pf_r =
      b.Select(b.ICmp(SsaCmpPred::kULt, ahead, p_end), ahead, lp.iv);
  const SsaValueId pf_h =
      b.LoadAt(p_mbuf, b.Sub(pf_r, p_begin), SsaType::I64(), 8);
  b.Prefetch(b.Gep(p_tbl, pf_h, 16), /*for_write=*/false, /*locality=*/1);
  const SsaValueId h =
      b.LoadAt(p_mbuf, b.Sub(lp.iv, p_begin), SsaType::I64(), 8);
  const SsaValueId k = b.LoadAt(p_keys, lp.iv, SsaType::I64(), 8);
  auto wl = b.BeginWhile("fp.w", std::array{h, empty});
  const SsaValueId pos = wl.carried[0];
  const SsaValueId key_idx = b.Shl(pos, one);
  const SsaValueId head =
      b.LoadAt(p_tbl, b.Or(key_idx, one), SsaType::I64(), 8);
  const SsaValueId skey = b.LoadAt(p_tbl, key_idx, SsaType::I64(), 8);
  const SsaValueId is_empty = b.ICmp(SsaCmpPred::kEq, head, empty);
  const SsaValueId is_hit =
      b.And(b.Not(is_empty), b.ICmp(SsaCmpPred::kEq, skey, k));
  const SsaValueId next_pos =
      b.And(b.Add(pos, one, SsaCheckMode::kNuw), p_mask);
  const SsaValueId wrapped = b.ICmp(SsaCmpPred::kEq, next_pos, h);
  b.BreakIf(b.Or(b.Or(is_empty, is_hit), wrapped),
            std::array{pos, b.Select(is_hit, head, empty)});
  const SsaValueId found = b.EndLoop(wl, std::array{next_pos, empty})[1];
  auto ih = b.BeginIf("fp.ap", b.ICmp(SsaCmpPred::kNe, found, empty),
                      std::array{SsaType::I64()});
  b.StoreAt(p_op, lp.carried[0], b.Trunc(lp.iv, SsaType::U32()), 4);
  b.StoreAt(p_ob, lp.carried[0], b.Trunc(found, SsaType::U32()), 4);
  const SsaValueId next_n = b.Add(lp.carried[0], one, SsaCheckMode::kNuw);
  b.BeginElse(ih, std::array{next_n});
  const SsaValueId n_out = b.EndIf(ih, std::array{lp.carried[0]})[0];
  const auto out = b.EndLoop(lp, std::array{n_out});
  b.Return(out[0]);
  auto& reg = b.Program().regions[lp.region];
  reg.working_set_bytes_val = p_ws;
  reg.l3_per_core_bytes = 1ULL << 20U;
  reg.amac_scratch_base = amac_scr;
  reg.amac_scratch_capacity = 2048U;
  reg.amac_scratch_alias = a_mbuf;
  return std::move(b).Finish();
}

TEST(LambSsaTest, L29GroupPrefetchFlatPairsProbeShapeParity) {
  LambSsaOptOptions opts;
  opts.allow_stack_scratch = false;
  LambSsaProgram lowered = MakeGpFlatPairsProgram("l29_fp_opt");
  const auto st = OptimizeLambSsa(lowered, opts);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
  EXPECT_EQ(st.Value().regime_dispatches_inserted, 1U);
  const GpLoweredShape shape = InspectGpLowering(lowered);
  EXPECT_EQ(shape.group, 32U);  // {h, k, pos, out} = 32 B slots.
  EXPECT_TRUE(shape.has_all_stages);
  // Key and head share the slot's cache line: a single prefetch per
  // unresolved hop.
  EXPECT_EQ(shape.s1_prefetches, 1U);
  EXPECT_EQ(shape.hop_prefetches, 0U);
  EXPECT_EQ(shape.done_prefetches, 0U);
  EXPECT_EQ(shape.next_prefetches, 1U);
  EXPECT_FALSE(shape.has_alloca);

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";
  using Fn = int64_t (*)(const int64_t*, const int64_t*, int64_t*, uint32_t*,
                         uint32_t*, int64_t, int64_t, int64_t, int64_t);
  SsaIrDumpCapture cap;
  auto mod =
      CompileLambSsaModule(MakeGpFlatPairsProgram("l29_fp"),
                           jit_detail::JitCompileTier::kTierA, "l29_fp", opts);
  ASSERT_TRUE(mod.Valid());
  const std::string ll = cap.ReadSingleLl("l29_fp");
  EXPECT_EQ(ll.find(" alloca "), std::string::npos);
  EXPECT_NE(ll.find(".gp.walk"), std::string::npos);
  EXPECT_NE(ll.find("llvm.prefetch"), std::string::npos);
  auto fn = reinterpret_cast<Fn>(mod.Address("l29_fp"));
  ASSERT_NE(fn, nullptr);

  constexpr int64_t kGpWs = int64_t{1} << 30;
  constexpr int64_t kSerialWs = 1024;
  auto run_case = [&](size_t mask, size_t fill, size_t n, int64_t begin,
                      const std::string& what) {
    // Clustered buckets (`key % 37`) at high load build long probe runs.
    std::vector<int64_t> tbl(2U * (mask + 1U), -1);
    auto bucket_of = [&](int64_t key) {
      return static_cast<int64_t>(static_cast<uint64_t>(key % 37) & mask);
    };
    for (size_t i = 0; i < fill; ++i) {
      const auto key = static_cast<int64_t>(3 * i + 1);
      auto p = static_cast<size_t>(bucket_of(key));
      while (tbl[2U * p + 1U] != -1) p = (p + 1U) & mask;
      tbl[2U * p] = key;
      tbl[2U * p + 1U] = static_cast<int64_t>(i);
    }
    std::vector<int64_t> keys(n);
    alignas(64) std::array<int64_t, 1024 + 256> mbuf{};
    for (size_t r = 0; r < n; ++r) {
      keys[r] = r % 3 == 0 ? static_cast<int64_t>(3 * (r % (fill + 5)) + 1)
                           : static_cast<int64_t>(3 * r + 2);
    }
    for (size_t r = static_cast<size_t>(begin); r < n; ++r) {
      mbuf[r - static_cast<size_t>(begin)] = bucket_of(keys[r]);
    }
    std::vector<uint32_t> want_op, want_ob;
    for (size_t r = static_cast<size_t>(begin); r < n; ++r) {
      const auto h = static_cast<size_t>(bucket_of(keys[r]));
      size_t p = h;
      int64_t found = -1;
      while (true) {
        const int64_t hd = tbl[2U * p + 1U];
        if (hd == -1) break;
        if (tbl[2U * p] == keys[r]) {
          found = hd;
          break;
        }
        p = (p + 1U) & mask;
        if (p == h) break;
      }
      if (found != -1) {
        want_op.push_back(static_cast<uint32_t>(r));
        want_ob.push_back(static_cast<uint32_t>(found));
      }
    }
    for (const int64_t ws : {kGpWs, kSerialWs}) {
      std::vector<uint32_t> op(n + 1U, 0xDEADBEEFU), ob(n + 1U, 0xDEADBEEFU);
      const int64_t got =
          fn(keys.data(), tbl.data(), mbuf.data(), op.data(), ob.data(),
             static_cast<int64_t>(mask), begin, static_cast<int64_t>(n), ws);
      ASSERT_EQ(got, static_cast<int64_t>(want_op.size()))
          << what << " ws=" << ws;
      op.resize(want_op.size());
      ob.resize(want_ob.size());
      EXPECT_EQ(op, want_op) << what << " ws=" << ws;
      EXPECT_EQ(ob, want_ob) << what << " ws=" << ws;
    }
  };
  for (const size_t n : {size_t{0}, size_t{1}, size_t{31}, size_t{32},
                         size_t{33}, size_t{71}, size_t{1024}}) {
    run_case(1023U, 900U, n, 0, "dense n=" + std::to_string(n));
  }
  run_case(1023U, 900U, 1024U, 5, "begin=5");
  run_case(1023U, 0U, 256U, 0, "empty table");
  run_case(63U, 64U, 200U, 0, "full table wrap");
}

TEST(LambSsaTest, L29GroupPrefetchRemapsS0DefinedSecondaryBase) {
  // The secondary chained load `next[cur]` reads through a per-row base
  // pointer loaded in S0, so its prefetch must use the spilled row value.
  auto make = [](const std::string& name, uint32_t cap) {
    LambSsaBuilder b(name, SsaType::I64(), "l29_s0b");
    const uint8_t a_keys = b.AddAliasDomain("keys", /*readonly=*/true);
    const uint8_t a_heads = b.AddAliasDomain("heads", /*readonly=*/true);
    const uint8_t a_nkey = b.AddAliasDomain("nkey", /*readonly=*/true);
    const uint8_t a_bases = b.AddAliasDomain("bases", /*readonly=*/true);
    const uint8_t a_nnext = b.AddAliasDomain("nnext", /*readonly=*/true);
    const SsaValueId p_keys = b.AddParam(SsaParam{.name = "keys",
                                                  .type = SsaType::Ptr(a_keys),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_heads =
        b.AddParam(SsaParam{.name = "heads",
                            .type = SsaType::Ptr(a_heads),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_nkey = b.AddParam(SsaParam{.name = "nkey",
                                                  .type = SsaType::Ptr(a_nkey),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_bases =
        b.AddParam(SsaParam{.name = "bases",
                            .type = SsaType::Ptr(a_bases),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const GpScratch gp_scr = AddGpScratchParam(b);
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId z32 = b.ConstI(SsaType::U32(), 0);
    const SsaValueId end32 = b.ConstI(SsaType::U32(), UINT32_MAX);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "s0b", z, p_n, std::array{z}, 1);
    const SsaValueId key = b.LoadAt(p_keys, lp.iv, SsaType::I64());
    const SsaValueId head = b.LoadAt(p_heads, lp.iv, SsaType::U32());
    const SsaValueId next_base =
        b.LoadAt(p_bases, lp.iv, SsaType::Ptr(a_nnext), 8);
    auto wh = b.BeginWhile("s0b.w", std::array{head});
    const SsaValueId cur = wh.carried[0];
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur, end32);
    const SsaValueId safe = b.ZExt(b.Select(is_end, z32, cur), SsaType::I64());
    const SsaValueId ck = b.LoadAt(p_nkey, safe, SsaType::I64());
    b.SetInstLocality(ck, SsaMemLocality::kChained);
    b.BreakIf(b.Or(is_end, b.ICmp(SsaCmpPred::kEq, ck, key)), std::array{cur});
    const SsaValueId nxt = b.LoadAt(next_base, safe, SsaType::U32());
    const SsaValueId res = b.EndLoop(wh, std::array{nxt})[0];
    const SsaValueId hit = b.ICmp(SsaCmpPred::kNe, res, end32);
    const auto out = b.EndLoop(
        lp, std::array{b.Add(lp.carried[0], b.Select(hit, b.ConstI64(1), z))});
    b.Return(out[0]);
    if (cap > 0U) AttachGpScratch(b, lp.region, gp_scr, cap);
    return std::move(b).Finish();
  };
  LambSsaOptOptions opts;
  opts.allow_stack_scratch = false;
  opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  LambSsaProgram lowered = make("l29_s0b_opt", 2048U);
  const auto st = OptimizeLambSsa(lowered, opts);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().amac_loops_lowered, 1U);
  EXPECT_TRUE(VerifyLambSsa(lowered).ok());
  const GpLoweredShape shape = InspectGpLowering(lowered);
  EXPECT_EQ(shape.s1_prefetches, 2U);
  EXPECT_EQ(shape.hop_prefetches, 0U);
  EXPECT_EQ(shape.done_prefetches, 0U);
  EXPECT_EQ(shape.next_prefetches, 2U);

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";
  using Fn = int64_t (*)(const int64_t*, const uint32_t*, const int64_t*,
                         const uint32_t* const*, int64_t, uint8_t*);
  LambSsaOptOptions ref_opts = opts;
  ref_opts.enable_micro_buffer = false;
  auto gp_mod =
      CompileLambSsaModule(make("l29_s0b", 2048U),
                           jit_detail::JitCompileTier::kTierA, "l29_s0b", opts);
  auto ref_mod = CompileLambSsaModule(make("l29_s0b_ref", 0U),
                                      jit_detail::JitCompileTier::kTierA,
                                      "l29_s0b_ref", ref_opts);
  ASSERT_TRUE(gp_mod.Valid() && ref_mod.Valid());
  auto gp_fn = reinterpret_cast<Fn>(gp_mod.Address("l29_s0b"));
  auto ref_fn = reinterpret_cast<Fn>(ref_mod.Address("l29_s0b_ref"));
  ASSERT_NE(gp_fn, nullptr);
  ASSERT_NE(ref_fn, nullptr);

  const GpChainData d = MakeGpChainData(200U, /*all_empty=*/false);
  // Two copies of `next[]` so rows really use different base pointers.
  const std::vector<uint32_t> next_a = d.nnext;
  const std::vector<uint32_t> next_b = d.nnext;
  std::vector<const uint32_t*> bases(d.keys.size());
  for (size_t i = 0; i < bases.size(); ++i) {
    bases[i] = i % 2 == 0 ? next_a.data() : next_b.data();
  }
  alignas(64) std::array<uint8_t, 2048> scratch{};
  const auto n = static_cast<int64_t>(d.keys.size());

  const int64_t want = ref_fn(d.keys.data(), d.heads.data(), d.nkey.data(),
                              bases.data(), n, nullptr);
  const int64_t got = gp_fn(d.keys.data(), d.heads.data(), d.nkey.data(),
                            bases.data(), n, scratch.data());

  EXPECT_EQ(got, want);
  EXPECT_GT(want, 0);
}

TEST(LambSsaTest, L29GroupPrefetchSkipsPrefetchOnResolvedRows) {
  // On resolved rows, `chain_break_yields` may hold a payload or sentinel
  // (e.g. `UINT32_MAX` or a negative/large row ID) rather than a next-chain
  // slot. Prefetches must execute only inside `.gp.next` using
  // `chain_next_yields`, never unconditionally in `.gp.hop` or `.gp.done`.
  auto make_sentinel_chain = [](const std::string& name, uint32_t cap) {
    LambSsaBuilder b(name, SsaType::I64(), "l29_skip_pf");
    const uint8_t a_keys = b.AddAliasDomain("keys", /*readonly=*/true);
    const uint8_t a_heads = b.AddAliasDomain("heads", /*readonly=*/true);
    const uint8_t a_nkey = b.AddAliasDomain("nkey", /*readonly=*/true);
    const uint8_t a_nnext = b.AddAliasDomain("nnext", /*readonly=*/true);
    const SsaValueId p_keys = b.AddParam(SsaParam{.name = "keys",
                                                  .type = SsaType::Ptr(a_keys),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_heads =
        b.AddParam(SsaParam{.name = "heads",
                            .type = SsaType::Ptr(a_heads),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_nkey = b.AddParam(SsaParam{.name = "nkey",
                                                  .type = SsaType::Ptr(a_nkey),
                                                  .noalias = true,
                                                  .readonly = true});
    const SsaValueId p_nnext =
        b.AddParam(SsaParam{.name = "nnext",
                            .type = SsaType::Ptr(a_nnext),
                            .noalias = true,
                            .readonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});
    const GpScratch gp_scr = AddGpScratchParam(b);
    const SsaValueId z = b.ConstI64(0);
    const SsaValueId z32 = b.ConstI(SsaType::U32(), 0);
    const SsaValueId end32 = b.ConstI(SsaType::U32(), UINT32_MAX);
    // Deliberately bogus payload returned on hit (not a valid chain slot).
    const SsaValueId hit_payload = b.ConstI(SsaType::U32(), 0x7FFF0000U);
    auto lp =
        b.BeginLoop(SsaRegionKind::kLoopVec, "skp", z, p_n, std::array{z}, 1);
    const SsaValueId key = b.LoadAt(p_keys, lp.iv, SsaType::I64());
    const SsaValueId head = b.LoadAt(p_heads, lp.iv, SsaType::U32());
    auto wh = b.BeginWhile("skp.w", std::array{head});
    const SsaValueId cur = wh.carried[0];
    const SsaValueId is_end = b.ICmp(SsaCmpPred::kEq, cur, end32);
    const SsaValueId safe = b.ZExt(b.Select(is_end, z32, cur), SsaType::I64());
    const SsaValueId ck = b.LoadAt(p_nkey, safe, SsaType::I64());
    b.SetInstLocality(ck, SsaMemLocality::kChained);
    const SsaValueId is_hit =
        b.And(b.Not(is_end), b.ICmp(SsaCmpPred::kEq, ck, key));
    b.BreakIf(b.Or(is_end, is_hit),
              std::array{b.Select(is_hit, hit_payload, end32)});
    const SsaValueId nxt = b.LoadAt(p_nnext, safe, SsaType::U32());
    const SsaValueId res = b.EndLoop(wh, std::array{nxt})[0];
    const SsaValueId found = b.ICmp(SsaCmpPred::kEq, res, hit_payload);
    const auto out = b.EndLoop(
        lp,
        std::array{b.Add(lp.carried[0], b.Select(found, b.ConstI64(1), z))});
    b.Return(out[0]);
    if (cap > 0U) AttachGpScratch(b, lp.region, gp_scr, cap);
    return std::move(b).Finish();
  };

  LambSsaOptOptions opts;
  opts.allow_stack_scratch = false;
  opts.working_set.regime = SsaWorkingSetRegime::kExceedsL3Amac;
  LambSsaProgram lowered = make_sentinel_chain("l29_skip_pf_opt", 2048U);
  const auto st = OptimizeLambSsa(lowered, opts);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  ASSERT_EQ(st.Value().amac_loops_lowered, 1U);
  ASSERT_TRUE(VerifyLambSsa(lowered).ok());

  const GpLoweredShape shape = InspectGpLowering(lowered);
  EXPECT_EQ(shape.s1_prefetches, 2U);
  EXPECT_EQ(shape.hop_prefetches, 0U);
  EXPECT_EQ(shape.done_prefetches, 0U);
  EXPECT_EQ(shape.next_prefetches, 2U);

  // Confirm the bogus `0x7FFF0000` break payload never feeds a prefetch GEP.
  for (const auto& reg : lowered.regions) {
    if (!reg.tag.ends_with(".gp.next")) continue;
    for (const SsaInstId id : reg.insts) {
      if (lowered.insts[id].op != SsaOp::kPrefetch) continue;
      const SsaValueId addr = lowered.Operand(id, 0);
      ASSERT_EQ(lowered.insts[addr].op, SsaOp::kGep);
      const SsaValueId idx = lowered.Operand(addr, 1);
      EXPECT_NE(lowered.insts[idx].imm, static_cast<int64_t>(0x7FFF0000U));
    }
  }

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";
  using Fn = int64_t (*)(const int64_t*, const uint32_t*, const int64_t*,
                         const uint32_t*, int64_t, uint8_t*);
  LambSsaOptOptions ref_opts = opts;
  ref_opts.enable_micro_buffer = false;
  auto gp_mod = CompileLambSsaModule(make_sentinel_chain("l29_skip_pf", 2048U),
                                     jit_detail::JitCompileTier::kTierA,
                                     "l29_skip_pf", opts);
  auto ref_mod = CompileLambSsaModule(
      make_sentinel_chain("l29_skip_pf_ref", 0U),
      jit_detail::JitCompileTier::kTierA, "l29_skip_pf_ref", ref_opts);
  ASSERT_TRUE(gp_mod.Valid() && ref_mod.Valid());
  auto gp_fn = reinterpret_cast<Fn>(gp_mod.Address("l29_skip_pf"));
  auto ref_fn = reinterpret_cast<Fn>(ref_mod.Address("l29_skip_pf_ref"));
  ASSERT_NE(gp_fn, nullptr);
  ASSERT_NE(ref_fn, nullptr);

  alignas(64) std::array<uint8_t, 2048> scratch{};
  auto check_data = [&](const GpChainData& d, const char* label) {
    const auto n = static_cast<int64_t>(d.keys.size());
    const int64_t want = ref_fn(d.keys.data(), d.heads.data(), d.nkey.data(),
                                d.nnext.data(), n, nullptr);
    const int64_t got = gp_fn(d.keys.data(), d.heads.data(), d.nkey.data(),
                              d.nnext.data(), n, scratch.data());
    EXPECT_EQ(got, want) << label;
  };
  check_data(MakeGpChainData(128U, /*all_empty=*/true), "all_empty_sentinel");
  check_data(MakeGpChainData(128U, /*all_empty=*/false), "mixed_chains");
  GpChainData all_hit = MakeGpChainData(64U, /*all_empty=*/true);
  all_hit.nkey = all_hit.keys;
  all_hit.nnext.assign(64U, UINT32_MAX);
  for (uint32_t i = 0; i < 64U; ++i) all_hit.heads[i] = i;
  all_hit.keys[0] = -42;
  all_hit.nkey[0] = -42;
  check_data(all_hit, "all_resolved_with_negative_key");
}

TEST(LambSsaTest, SsaFactTableMeetLatticeLaws) {
  const SsaFact empty{};
  EXPECT_FALSE(empty.HasAny());

  SsaFact a;
  a.null_state = NullState::kNotNull;
  a.null_strength = FactStrength::kProven;
  a.int_range = IntRange::Bounded(0, 10);
  a.int_range_strength = FactStrength::kGuarded;
  a.double_range = DoubleRange::Finite(-1.0, 5.0);
  a.double_range_strength = FactStrength::kProven;
  a.slice_len_class = SsaSliceLenClass::kFixedLen;
  a.fixed_slice_len = 8;
  a.slice_strength = FactStrength::kGuarded;
  a.unique_keys = true;
  a.unique_strength = FactStrength::kProven;

  SsaFact b;
  b.null_state = NullState::kNotNull;
  b.null_strength = FactStrength::kGuarded;
  b.int_range = IntRange::Bounded(5, 20);
  b.int_range_strength = FactStrength::kProven;
  b.double_range = DoubleRange::Finite(2.0, 10.0);
  b.double_range_strength = FactStrength::kGuarded;
  b.slice_len_class = SsaSliceLenClass::kFixedLen;
  b.fixed_slice_len = 8;
  b.slice_strength = FactStrength::kProven;
  b.unique_keys = true;
  b.unique_strength = FactStrength::kGuarded;

  SsaFact c;
  c.null_state = NullState::kAlwaysNull;
  c.null_strength = FactStrength::kProven;
  c.int_range = IntRange::Bounded(-5, 7);
  c.int_range_strength = FactStrength::kProven;
  c.double_range = DoubleRange::Finite(0.0, 1.0);
  c.double_range_strength = FactStrength::kProven;
  c.slice_len_class = SsaSliceLenClass::kInline12ZeroPadded;
  c.slice_strength = FactStrength::kProven;
  c.unique_keys = true;
  c.unique_strength = FactStrength::kProven;

  EXPECT_EQ(SsaFact::Meet(a, a), a);
  EXPECT_FALSE(SsaFact::Meet(a, empty).HasAny());
  EXPECT_FALSE(SsaFact::Meet(empty, a).HasAny());
  EXPECT_EQ(SsaFact::Meet(a, b), SsaFact::Meet(b, a));
  EXPECT_EQ(SsaFact::Meet(SsaFact::Meet(a, b), c),
            SsaFact::Meet(a, SsaFact::Meet(b, c)));

  const SsaFact ab = SsaFact::Meet(a, b);
  EXPECT_EQ(ab.null_state, NullState::kNotNull);
  EXPECT_EQ(ab.null_strength, FactStrength::kGuarded);
  EXPECT_EQ(ab.int_range, IntRange::Bounded(0, 20));
  EXPECT_EQ(ab.int_range_strength, FactStrength::kGuarded);
  EXPECT_EQ(ab.double_range, DoubleRange::Finite(-1.0, 10.0));
  EXPECT_EQ(ab.double_range_strength, FactStrength::kGuarded);
  EXPECT_EQ(ab.slice_len_class, SsaSliceLenClass::kFixedLen);
  EXPECT_EQ(ab.fixed_slice_len, 8U);
  EXPECT_EQ(ab.slice_strength, FactStrength::kGuarded);
  EXPECT_TRUE(ab.unique_keys);
  EXPECT_EQ(ab.unique_strength, FactStrength::kGuarded);

  const SsaFact abc = SsaFact::Meet(ab, c);
  EXPECT_EQ(abc.null_state, NullState::kMayNull);
  EXPECT_EQ(abc.null_strength, FactStrength::kNone);
  EXPECT_EQ(abc.slice_len_class, SsaSliceLenClass::kGeneral);
  EXPECT_EQ(abc.fixed_slice_len, 0U);
  EXPECT_EQ(abc.slice_strength, FactStrength::kGuarded);

  SsaFactTable ta;
  SsaFactTable tb;
  ta.SetValueFact(0, a);
  ta.SetValueFact(1, c);
  ta.SetSlotFact(0, a);
  tb.SetValueFact(0, b);
  tb.SetSlotFact(0, b);
  const SsaFactTable tm = SsaFactTable::Meet(ta, tb);
  ASSERT_NE(tm.FindValueFact(0), nullptr);
  EXPECT_EQ(*tm.FindValueFact(0), ab);
  EXPECT_EQ(tm.FindValueFact(1), nullptr);
  ASSERT_NE(tm.FindSlotFact(0), nullptr);
  EXPECT_EQ(*tm.FindSlotFact(0), ab);
}

TEST(LambSsaTest, VerifierRejectsInvalidSsaFactTable) {
  auto make_prog = []() {
    LambSsaBuilder b("fact_verify", SsaType::I64());
    const SsaValueId p =
        b.AddParam(SsaParam{.name = "x", .type = SsaType::I64()});
    b.Return(p);
    return std::move(b).Finish();
  };

  LambSsaProgram bad_val = make_prog();
  bad_val.facts.value_facts.push_back(SsaValueFact{
      .value_id = 999,
      .fact = SsaFact{.int_range = IntRange::Bounded(0, 10),
                      .int_range_strength = FactStrength::kProven}});
  EXPECT_FALSE(VerifyLambSsa(bad_val).ok());

  LambSsaProgram bad_slot = make_prog();
  bad_slot.facts.slot_facts.push_back(
      SsaSlotFact{.param_idx = 5,
                  .fact = SsaFact{.null_state = NullState::kNotNull,
                                  .null_strength = FactStrength::kGuarded}});
  EXPECT_FALSE(VerifyLambSsa(bad_slot).ok());

  LambSsaProgram bad_empty = make_prog();
  bad_empty.facts.slot_facts.push_back(
      SsaSlotFact{.param_idx = 0,
                  .fact = SsaFact{.null_state = NullState::kMayNull,
                                  .null_strength = FactStrength::kProven}});
  EXPECT_FALSE(VerifyLambSsa(bad_empty).ok());

  LambSsaProgram bad_dup = make_prog();
  const SsaFact f{.int_range = IntRange::Bounded(1, 5),
                  .int_range_strength = FactStrength::kGuarded};
  bad_dup.facts.slot_facts.push_back(SsaSlotFact{.param_idx = 0, .fact = f});
  bad_dup.facts.slot_facts.push_back(SsaSlotFact{.param_idx = 0, .fact = f});
  EXPECT_FALSE(VerifyLambSsa(bad_dup).ok());

  LambSsaProgram bad_fixed = make_prog();
  bad_fixed.facts.slot_facts.push_back(
      SsaSlotFact{.param_idx = 0,
                  .fact = SsaFact{.slice_len_class = SsaSliceLenClass::kGeneral,
                                  .fixed_slice_len = 8,
                                  .slice_strength = FactStrength::kProven}});
  EXPECT_FALSE(VerifyLambSsa(bad_fixed).ok());

  LambSsaProgram bad_unique = make_prog();
  bad_unique.facts.slot_facts.push_back(
      SsaSlotFact{.param_idx = 0,
                  .fact = SsaFact{.unique_keys = false,
                                  .unique_strength = FactStrength::kGuarded}});
  EXPECT_FALSE(VerifyLambSsa(bad_unique).ok());
}

TEST(LambSsaTest, FactTableSeedsLatticeFoldAndUnswitchAndHonorsTierD) {
  auto make_fact_prog = [](std::string name) {
    LambSsaBuilder b(std::move(name), SsaType::I64(), "tl_facts");
    const uint8_t a_ptr = b.AddAliasDomain("p", /*readonly=*/true);
    const SsaValueId p_ptr = b.AddParam(
        SsaParam{.name = "p", .type = SsaType::Ptr(a_ptr), .readonly = true});
    const SsaValueId p_i =
        b.AddParam(SsaParam{.name = "i", .type = SsaType::I64()});
    const SsaValueId p_d =
        b.AddParam(SsaParam{.name = "d", .type = SsaType::F64()});

    const SsaValueId not_null = b.IsNotNullPtr(p_ptr);
    const SsaValueId d_bits = b.BitCast(p_d, SsaType::I64());
    const SsaValueId is_fin = b.IsFinite(d_bits);
    const SsaValueId in_bounds = b.ICmp(SsaCmpPred::kSLt, p_i, b.ConstI64(100));
    const SsaValueId cond = b.LAnd(b.LAnd(not_null, is_fin), in_bounds);
    auto ih = b.BeginIf("seeded", cond, std::array{SsaType::I64()});
    const SsaValueId sum = b.Add(p_i, b.ConstI64(7), SsaCheckMode::kCheckedOvf);
    b.BeginElse(ih, std::array{sum});
    const auto out = b.EndIf(ih, std::array{b.ConstI64(-1)});
    b.Return(out[0]);

    LambSsaProgram prog = std::move(b).Finish();
    prog.facts.SetSlotFact(0, SsaFact{.null_state = NullState::kNotNull,
                                      .null_strength = FactStrength::kGuarded});
    prog.facts.SetSlotFact(
        1, SsaFact{.int_range = IntRange::Bounded(0, 50),
                   .int_range_strength = FactStrength::kProven});
    prog.facts.SetSlotFact(
        2, SsaFact{.double_range = DoubleRange::Finite(-10.0, 10.0),
                   .double_range_strength = FactStrength::kGuarded});
    return prog;
  };

  LambSsaProgram prog = make_fact_prog("fact_fold");
  ASSERT_TRUE(VerifyLambSsa(prog).ok());
  const auto st = OptimizeLambSsa(prog);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().const_cmp_folded, 3U);
  EXPECT_GE(st.Value().double_range_proven, 1U);
  EXPECT_GE(st.Value().dead_regions_removed, 1U);
  EXPECT_GE(st.Value().ovf_checks_elided, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());

  // Unswitch also flattens dead `kIf` from seeded null fact when
  // `enable_lattice_fold` is true, and leaves it untouched when false (Tier D).
  LambSsaProgram tier_d_prog = make_fact_prog("fact_tier_d");
  LambSsaOptOptions d_opts;
  d_opts.enable_lattice_fold = false;
  const auto dst = OptimizeLambSsa(tier_d_prog, d_opts);
  ASSERT_TRUE(dst.HasValue()) << dst.GetStatus().GetMessage();
  EXPECT_EQ(dst.Value().const_cmp_folded, 0U);
  EXPECT_EQ(dst.Value().double_range_proven, 0U);
  EXPECT_EQ(dst.Value().dead_regions_removed, 0U);
  EXPECT_EQ(dst.Value().ovf_checks_elided, 0U);

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  SsaIrDumpCapture dump;
  auto b_mod = CompileLambSsaModule(
      make_fact_prog("fact_b"), jit_detail::JitCompileTier::kTierB, "fact_b");
  auto d_mod = CompileLambSsaModule(
      make_fact_prog("fact_d"), jit_detail::JitCompileTier::kTierD, "fact_d");
  ASSERT_TRUE(b_mod.Valid() && d_mod.Valid());

  using Fn = int64_t (*)(const uint8_t*, int64_t, double);
  auto fb = reinterpret_cast<Fn>(b_mod.Address("fact_b"));
  auto fd = reinterpret_cast<Fn>(d_mod.Address("fact_d"));
  ASSERT_NE(fb, nullptr);
  ASSERT_NE(fd, nullptr);
  uint8_t dummy = 0;
  EXPECT_EQ(fb(&dummy, 12, 3.5), 19);
  EXPECT_EQ(fd(&dummy, 12, 3.5), 19);
  // Tier D does not fold seeded facts, so an out-of-fact input still takes the
  // else branch on Tier D.
  EXPECT_EQ(fd(nullptr, 12, 3.5), -1);

  const std::string b_ll = dump.ReadSingleLl("fact_b");
  EXPECT_EQ(b_ll.find("icmp"), std::string::npos) << b_ll;
  const std::string d_ll = dump.ReadSingleLl("fact_d");
  EXPECT_NE(d_ll.find("icmp"), std::string::npos) << d_ll;
}

TEST(LambSsaTest, FactTableValueFactAlwaysNullFolds) {
  LambSsaBuilder b("fact_always_null", SsaType::I64());
  const SsaValueId p_ptr =
      b.AddParam(SsaParam{.name = "p", .type = SsaType::Ptr()});
  const SsaValueId is_null = b.IsNullPtr(p_ptr);
  const SsaValueId res = b.Select(is_null, b.ConstI64(42), b.ConstI64(99));
  b.Return(res);

  LambSsaProgram prog = std::move(b).Finish();
  prog.facts.SetValueFact(p_ptr,
                          SsaFact{.null_state = NullState::kAlwaysNull,
                                  .null_strength = FactStrength::kProven});
  const auto st = OptimizeLambSsa(prog);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().const_cmp_folded, 1U);
  EXPECT_TRUE(VerifyLambSsa(prog).ok());
  const std::string ir = ExplainLambSsa(prog);
  EXPECT_EQ(ir.find("is_null"), std::string::npos) << ir;
}

TEST(LambSsaTest, FactTableSurvivesDerivedOpTransferFunctions) {
  auto make_derived_prog = [](std::string name, bool with_facts,
                              bool use_fdiv_sel) {
    LambSsaBuilder b(std::move(name), SsaType::I64(), "tl_derived_facts");
    const SsaValueId p_cond =
        b.AddParam(SsaParam{.name = "cond", .type = SsaType::Bool(1)});
    const SsaValueId p_a =
        b.AddParam(SsaParam{.name = "a", .type = SsaType::F64()});
    const SsaValueId p_b =
        b.AddParam(SsaParam{.name = "b", .type = SsaType::F64()});
    const SsaValueId p_i =
        b.AddParam(SsaParam{.name = "i", .type = SsaType::I64()});
    const SsaValueId p_j =
        b.AddParam(SsaParam{.name = "j", .type = SsaType::I64()});

    const SsaValueId fadd = b.FAdd(p_a, p_b);
    const SsaValueId fdiv = b.FDiv(p_a, p_b);
    const SsaValueId fsel = b.Select(p_cond, fadd, fdiv);
    const SsaValueId target = use_fdiv_sel ? fsel : fadd;

    // Derived integer ops whose inputs have wide-but-overflow-free ranges so
    // transfer functions overwrite `ranges[id]`/`known_bits[id]` unless seeded
    // value facts are re-applied.
    const SsaValueId iadd = b.Add(p_i, p_j, SsaCheckMode::kNsw);
    const SsaValueId isel = b.Select(p_cond, iadd, p_j);
    const SsaValueId ovf_add =
        b.Add(iadd, b.ConstI64(INT64_MAX - 60), SsaCheckMode::kCheckedOvf);
    const SsaValueId ovf_sel =
        b.Add(isel, b.ConstI64(INT64_MAX - 60), SsaCheckMode::kCheckedOvf);
    const SsaValueId fin_fadd = b.IsFinite(b.BitCast(fadd, SsaType::I64()));
    const SsaValueId nan_fdiv = b.IsNaN(fdiv);
    const SsaValueId fin_target = b.IsFinite(b.BitCast(target, SsaType::I64()));
    const SsaValueId keep = b.And(fin_fadd, b.And(b.Not(nan_fdiv), fin_target));
    const SsaValueId sum = b.Add(ovf_add, ovf_sel, SsaCheckMode::kWrap);
    b.Return(b.Select(keep, sum, b.ConstI64(-1)));

    LambSsaProgram prog = std::move(b).Finish();
    if (with_facts) {
      // Wide finite inputs: `FAdd`/`FDiv` transfers produce `Full()` / `Inf`,
      // so folding depends on the seeded value facts surviving transfer.
      const SsaFact wide_f{.double_range = DoubleRange::Finite(-1e308, 1e308),
                           .double_range_strength = FactStrength::kGuarded};
      prog.facts.SetSlotFact(1, wide_f);
      prog.facts.SetSlotFact(2, wide_f);
      const SsaFact tight_f{.double_range = DoubleRange::Finite(-10.0, 10.0),
                            .double_range_strength = FactStrength::kGuarded};
      prog.facts.SetValueFact(fadd, tight_f);
      prog.facts.SetValueFact(fdiv, tight_f);
      prog.facts.SetValueFact(fsel, tight_f);

      // `i, j in [0, 1000]` makes `iadd` overflow-free with computed range
      // `[0, 2000]`, which cannot prove `ovf_add`/`ovf_sel` safe without the
      // tighter seeded `[0, 50]` value facts on `iadd` and `isel`.
      const SsaFact wide_i{.int_range = IntRange::Bounded(0, 1000),
                           .int_range_strength = FactStrength::kProven};
      prog.facts.SetSlotFact(3, wide_i);
      prog.facts.SetSlotFact(4, wide_i);
      const SsaFact tight_i{.int_range = IntRange::Bounded(0, 50),
                            .int_range_strength = FactStrength::kGuarded};
      prog.facts.SetValueFact(iadd, tight_i);
      prog.facts.SetValueFact(isel, tight_i);
    }
    return prog;
  };

  LambSsaProgram folded = make_derived_prog("derived_facts_on", true, true);
  ASSERT_TRUE(VerifyLambSsa(folded).ok());
  const auto st = OptimizeLambSsa(folded);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_EQ(st.Value().double_range_proven, 3U);
  EXPECT_EQ(st.Value().ovf_checks_elided, 2U);
  EXPECT_GE(st.Value().const_cmp_folded, 3U);
  EXPECT_TRUE(VerifyLambSsa(folded).ok());
  const std::string folded_ir = ExplainLambSsa(folded);
  EXPECT_EQ(folded_ir.find("is_finite"), std::string::npos) << folded_ir;
  EXPECT_EQ(folded_ir.find("is_nan"), std::string::npos) << folded_ir;

  // Negative case: without seeded derived facts, none of these fold.
  LambSsaProgram no_facts = make_derived_prog("derived_facts_off", false, true);
  const auto nst = OptimizeLambSsa(no_facts);
  ASSERT_TRUE(nst.HasValue()) << nst.GetStatus().GetMessage();
  EXPECT_EQ(nst.Value().double_range_proven, 0U);
  EXPECT_EQ(nst.Value().ovf_checks_elided, 0U);
  const std::string no_facts_ir = ExplainLambSsa(no_facts);
  EXPECT_NE(no_facts_ir.find("is_finite"), std::string::npos) << no_facts_ir;
  EXPECT_NE(no_facts_ir.find("is_nan"), std::string::npos) << no_facts_ir;

  // Tier D (`enable_lattice_fold = false`) leaves all checks untouched.
  LambSsaProgram tier_d = make_derived_prog("derived_facts_tier_d", true, true);
  LambSsaOptOptions d_opts;
  d_opts.enable_lattice_fold = false;
  const auto dst = OptimizeLambSsa(tier_d, d_opts);
  ASSERT_TRUE(dst.HasValue()) << dst.GetStatus().GetMessage();
  EXPECT_EQ(dst.Value().double_range_proven, 0U);
  EXPECT_EQ(dst.Value().ovf_checks_elided, 0U);
  const std::string tier_d_ir = ExplainLambSsa(tier_d);
  EXPECT_NE(tier_d_ir.find("is_finite"), std::string::npos) << tier_d_ir;
  EXPECT_NE(tier_d_ir.find("is_nan"), std::string::npos) << tier_d_ir;

  // Verify `fadd` seeded fact alone (without `fsel` fact) still folds cleanly.
  LambSsaProgram fadd_only =
      make_derived_prog("derived_facts_fadd", true, false);
  const auto fst = OptimizeLambSsa(fadd_only);
  ASSERT_TRUE(fst.HasValue()) << fst.GetStatus().GetMessage();
  EXPECT_EQ(fst.Value().double_range_proven, 3U);
}

TEST(LambSsaTest, SpecBitsEliminatesDeadBranchesAndEnforcesVariantCap) {
  constexpr uint64_t kBit0 = uint64_t{1} << 0;
  constexpr uint64_t kBit2 = uint64_t{1} << 2;
  constexpr uint64_t kBit5 = uint64_t{1} << 5;
  constexpr uint64_t kBit7 = uint64_t{1} << 7;
  constexpr uint64_t kSpecMask = kBit0 | kBit2 | kBit5;

  EXPECT_EQ(kMaxSpecVariants, 8U);
  EXPECT_TRUE(
      (SsaSpecBits{.mask = kSpecMask, .values = kBit2}).WithinVariantCap());
  EXPECT_EQ((SsaSpecBits{.mask = kSpecMask}).VariantCount(), 8U);
  EXPECT_FALSE((SsaSpecBits{.mask = 0x0FULL}).WithinVariantCap());
  EXPECT_EQ((SsaSpecBits{.mask = 0x0FULL}).VariantCount(), 16U);

  auto make_flag_prog = [](std::string name) {
    LambSsaBuilder b(std::move(name), SsaType::I64(), "tl_spec");
    const SsaValueId p_flags =
        b.AddParam(SsaParam{.name = "flags", .type = SsaType::U64()});
    const SsaValueId p_x =
        b.AddParam(SsaParam{.name = "x", .type = SsaType::I64()});
    const SsaValueId zero = b.ConstI(SsaType::U64(), 0);

    const SsaValueId b0 = b.ICmp(
        SsaCmpPred::kNe, b.And(p_flags, b.ConstI(SsaType::U64(), kBit0)), zero);
    auto if0 = b.BeginIf("flag0", b0, std::array{SsaType::I64()});
    const SsaValueId v0_t = b.Add(p_x, b.ConstI64(10));
    b.BeginElse(if0, std::array{v0_t});
    const SsaValueId v0_f = b.Add(p_x, b.ConstI64(1));
    const auto r0 = b.EndIf(if0, std::array{v0_f});

    const SsaValueId b2 = b.ICmp(
        SsaCmpPred::kNe, b.And(p_flags, b.ConstI(SsaType::U64(), kBit2)), zero);
    auto if2 = b.BeginIf("flag2", b2, std::array{SsaType::I64()});
    const SsaValueId v2_t = b.Mul(r0[0], b.ConstI64(3));
    b.BeginElse(if2, std::array{v2_t});
    const auto r2 = b.EndIf(if2, std::array{r0[0]});

    const SsaValueId b5 =
        b.Trunc(b.LShr(p_flags, b.ConstI(SsaType::U64(), 5)), SsaType::Bool(1));
    auto if5 = b.BeginIf("flag5", b5, std::array{SsaType::I64()});
    const SsaValueId v5_t = b.Sub(r2[0], b.ConstI64(7));
    b.BeginElse(if5, std::array{v5_t});
    const auto r5 = b.EndIf(if5, std::array{r2[0]});

    // Unspecialized bit 7 must stay dynamic.
    const SsaValueId b7 = b.ICmp(
        SsaCmpPred::kNe, b.And(p_flags, b.ConstI(SsaType::U64(), kBit7)), zero);
    auto if7 = b.BeginIf("flag7", b7, std::array{SsaType::I64()});
    const SsaValueId v7_t = b.Add(r5[0], b.ConstI64(100));
    b.BeginElse(if7, std::array{v7_t});
    const auto r7 = b.EndIf(if7, std::array{r5[0]});
    b.Return(r7[0]);
    return std::move(b).Finish();
  };

  // Cap enforcement: 4 bits (> kMaxSpecVariants=8) leaves program unchanged.
  LambSsaProgram over_cap = make_flag_prog("spec_over_cap");
  const size_t over_rewrites =
      ApplySpecBits(over_cap, SsaSpecBits{.flags_param = 0,
                                          .mask = kSpecMask | kBit7,
                                          .values = kBit0});
  EXPECT_EQ(over_rewrites, 0U);
  EXPECT_TRUE(VerifyLambSsa(over_cap).ok());

  // 3 bits (8 variants): eliminates all 3 specialized branches while keeping
  // unspecialized bit 7.
  LambSsaProgram spec_prog = make_flag_prog("spec_folded");
  LambSsaOptOptions spec_opts;
  spec_opts.spec_bits =
      SsaSpecBits{.flags_param = 0, .mask = kSpecMask, .values = kBit0 | kBit5};
  const auto st = OptimizeLambSsa(spec_prog, spec_opts);
  ASSERT_TRUE(st.HasValue()) << st.GetStatus().GetMessage();
  EXPECT_GE(st.Value().spec_bits_folded, 3U);
  EXPECT_GE(st.Value().dead_regions_removed, 3U);
  const std::string spec_ir = ExplainLambSsa(spec_prog);
  EXPECT_EQ(spec_ir.find("[flag0"), std::string::npos) << spec_ir;
  EXPECT_EQ(spec_ir.find("[flag2"), std::string::npos) << spec_ir;
  EXPECT_EQ(spec_ir.find("[flag5"), std::string::npos) << spec_ir;
  EXPECT_NE(spec_ir.find("[flag7"), std::string::npos) << spec_ir;

  // Also test partial-bit known-nonzero `(flags & (kBit0 | kBit7)) != 0`.
  {
    LambSsaBuilder pb("spec_partial", SsaType::Bool(1));
    const SsaValueId pf =
        pb.AddParam(SsaParam{.name = "flags", .type = SsaType::U64()});
    const SsaValueId m = pb.And(pf, pb.ConstI(SsaType::U64(), kBit0 | kBit7));
    const SsaValueId nz =
        pb.ICmp(SsaCmpPred::kNe, m, pb.ConstI(SsaType::U64(), 0));
    pb.Return(nz);
    LambSsaProgram pp = std::move(pb).Finish();
    EXPECT_EQ(
        ApplySpecBits(
            pp, SsaSpecBits{.flags_param = 0, .mask = kBit0, .values = kBit0}),
        1U);
    EXPECT_TRUE(VerifyLambSsa(pp).ok());
    const std::string pir = ExplainLambSsa(pp);
    EXPECT_EQ(pir.find("icmp"), std::string::npos) << pir;
  }

  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  using Fn = int64_t (*)(uint64_t, int64_t);
  auto gen_mod =
      CompileLambSsaModule(make_flag_prog("spec_gen"),
                           jit_detail::JitCompileTier::kTierA, "spec_gen");
  auto tier_d_mod = CompileLambSsaModule(make_flag_prog("spec_d"),
                                         jit_detail::JitCompileTier::kTierD,
                                         "spec_d", spec_opts);
  ASSERT_TRUE(gen_mod.Valid() && tier_d_mod.Valid());
  auto f_gen = reinterpret_cast<Fn>(gen_mod.Address("spec_gen"));
  auto f_d = reinterpret_cast<Fn>(tier_d_mod.Address("spec_d"));
  ASSERT_NE(f_gen, nullptr);
  ASSERT_NE(f_d, nullptr);

  // Verify parity across all 8 combinations of (kBit0, kBit2, kBit5) and both
  // values of dynamic bit kBit7.
  const std::array<uint64_t, 3> spec_bits{kBit0, kBit2, kBit5};
  for (uint64_t combo = 0; combo < kMaxSpecVariants; ++combo) {
    uint64_t vals = 0;
    for (size_t i = 0; i < spec_bits.size(); ++i) {
      if ((combo & (uint64_t{1} << i)) != 0U) vals |= spec_bits[i];
    }
    LambSsaOptOptions vopts;
    vopts.spec_bits =
        SsaSpecBits{.flags_param = 0, .mask = kSpecMask, .values = vals};
    const std::string fn_name = "spec_v" + std::to_string(combo);
    auto vmod = CompileLambSsaModule(make_flag_prog(fn_name),
                                     jit_detail::JitCompileTier::kTierA,
                                     fn_name, vopts);
    ASSERT_TRUE(vmod.Valid());
    auto f_v = reinterpret_cast<Fn>(vmod.Address(fn_name));
    ASSERT_NE(f_v, nullptr);
    for (const uint64_t extra : {uint64_t{0}, kBit7}) {
      const uint64_t flags = vals | extra;
      for (const int64_t x : {-5LL, 0LL, 17LL}) {
        const int64_t want = f_gen(flags, x);
        EXPECT_EQ(f_v(flags, x), want) << "combo=" << combo << " x=" << x;
        EXPECT_EQ(f_d(flags, x), want) << "tierD combo=" << combo << " x=" << x;
      }
    }
  }
  // Tier D must ignore spec_bits and still return the true result for a
  // different flag combination.
  EXPECT_EQ(f_d(kBit2, 10), f_gen(kBit2, 10));
}

TEST(LambSsaTest, VerifierRejectsMalformedSliceEq16AndBloomWordMask) {
  {
    LambSsaBuilder b("bad_slice_type", SsaType::Bool(1));
    const SsaValueId a =
        b.AddParam(SsaParam{.name = "a", .type = SsaType::I64()});
    const SsaValueId c =
        b.AddParam(SsaParam{.name = "c", .type = SsaType::I64()});
    const SsaValueId eq =
        b.Emit(SsaOp::kSliceEq16, SsaType::Bool(1), std::array{a, c});
    b.Return(eq);
    EXPECT_FALSE(VerifyLambSsa(b.Program()).ok());
  }
  {
    LambSsaBuilder b("bad_slice_lanes", SsaType::Bool(4));
    const SsaValueId a =
        b.AddParam(SsaParam{.name = "a", .type = SsaType::I128(4)});
    const SsaValueId c =
        b.AddParam(SsaParam{.name = "c", .type = SsaType::I128(1)});
    const SsaValueId eq =
        b.Emit(SsaOp::kSliceEq16, SsaType::Bool(4), std::array{a, c});
    b.Return(eq);
    EXPECT_FALSE(VerifyLambSsa(b.Program()).ok());
  }
  {
    LambSsaBuilder b("bad_slice_ret", SsaType::Bool(1));
    const SsaValueId a =
        b.AddParam(SsaParam{.name = "a", .type = SsaType::I128(4)});
    const SsaValueId c =
        b.AddParam(SsaParam{.name = "c", .type = SsaType::I128(4)});
    const SsaValueId eq =
        b.Emit(SsaOp::kSliceEq16, SsaType::Bool(1), std::array{a, c});
    b.Return(eq);
    EXPECT_FALSE(VerifyLambSsa(b.Program()).ok());
  }
  {
    LambSsaBuilder b("bad_bloom_type", SsaType::U32());
    const SsaValueId h =
        b.AddParam(SsaParam{.name = "h", .type = SsaType::U32()});
    const SsaValueId m =
        b.Emit(SsaOp::kBloomWordMask, SsaType::U32(), std::array{h});
    b.Return(m);
    EXPECT_FALSE(VerifyLambSsa(b.Program()).ok());
  }
  {
    LambSsaBuilder b("bad_bloom_lanes", SsaType::U64(4));
    const SsaValueId h =
        b.AddParam(SsaParam{.name = "h", .type = SsaType::U64(8)});
    const SsaValueId m =
        b.Emit(SsaOp::kBloomWordMask, SsaType::U64(4), std::array{h});
    b.Return(m);
    EXPECT_FALSE(VerifyLambSsa(b.Program()).ok());
  }
}

TEST(LambSsaTest, SliceEq16ParityAcrossWidths) {
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  const std::vector<std::pair<std::string, std::string>> pairs = {
      {"", ""},
      {"", "a"},
      {"a", "a"},
      {"a", "b"},
      {"abc", "abcd"},
      {"abcd", "abcd"},
      {"abcd", "abce"},
      {"abcd", "wbcd"},
      {"abcde", "abcde"},
      {"abcde", "abcdf"},
      {"12345678", "12345678"},
      {"12345678", "12345679"},
      {"123456789012", "123456789012"},
      {"123456789012", "123456789013"},
      {"123456789012", "023456789012"},
      {"123456789012", "12345678901"},
  };
  const size_t n = pairs.size();
  std::vector<StringSlice> lhs(n), rhs(n);
  std::vector<uint8_t> expected(n, 0);
  for (size_t i = 0; i < n; ++i) {
    lhs[i] = StringSlice::MakeInline(pairs[i].first);
    rhs[i] = StringSlice::MakeInline(pairs[i].second);
    ASSERT_TRUE(lhs[i].IsZeroPadded());
    ASSERT_TRUE(rhs[i].IsZeroPadded());
    expected[i] = lhs[i].Equals(rhs[i]) ? uint8_t{1} : uint8_t{0};
  }

  for (const uint8_t w : {uint8_t{1}, uint8_t{4}, uint8_t{8}}) {
    const std::string fn_name = "slice_eq16_w" + std::to_string(w);
    LambSsaBuilder b(fn_name, SsaType::Void(), "tl_slice_eq");
    b.Program().is_explicit_simd = w > 1;
    const uint8_t a_lhs = b.AddAliasDomain("lhs", /*readonly=*/true);
    const uint8_t a_rhs = b.AddAliasDomain("rhs", /*readonly=*/true);
    const uint8_t a_out = b.AddAliasDomain("out", /*readonly=*/false);
    const SsaValueId p_lhs = b.AddParam(SsaParam{.name = "lhs",
                                                 .type = SsaType::Ptr(a_lhs),
                                                 .noalias = true,
                                                 .readonly = true});
    const SsaValueId p_rhs = b.AddParam(SsaParam{.name = "rhs",
                                                 .type = SsaType::Ptr(a_rhs),
                                                 .noalias = true,
                                                 .readonly = true});
    const SsaValueId p_out = b.AddParam(SsaParam{.name = "out",
                                                 .type = SsaType::Ptr(a_out),
                                                 .noalias = true,
                                                 .writeonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});

    const SsaValueId zero = b.ConstI64(0);
    auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, "cmp", zero, p_n, {}, w);
    const SsaValueId lv = b.LoadAt(p_lhs, lh.iv, SsaType::I128(w), /*align=*/8);
    const SsaValueId rv = b.LoadAt(p_rhs, lh.iv, SsaType::I128(w), /*align=*/8);
    const SsaValueId eq = b.SliceEq16(lv, rv);
    const SsaValueId byte_eq = b.ZExt(eq, SsaType::U8(w));
    b.StoreAt(p_out, lh.iv, byte_eq, /*align=*/1);
    b.EndLoop(lh, {});
    b.Return();

    auto mod = CompileLambSsaModule(
        std::move(b).Finish(), jit_detail::JitCompileTier::kTierA, fn_name);
    ASSERT_TRUE(mod.Valid()) << fn_name;
    using Fn =
        void (*)(const StringSlice*, const StringSlice*, uint8_t*, int64_t);
    auto fn = reinterpret_cast<Fn>(mod.Address(fn_name));
    ASSERT_NE(fn, nullptr);

    std::vector<uint8_t> actual(n, 0xFF);
    fn(lhs.data(), rhs.data(), actual.data(), static_cast<int64_t>(n));
    EXPECT_EQ(actual, expected) << "w=" << static_cast<int>(w);
  }
}

TEST(LambSsaTest, BloomWordMaskParityAcrossWidths) {
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  std::vector<uint64_t> hashes = {
      0ULL,
      1ULL,
      63ULL,
      64ULL,
      0x3FULL,
      0xFC0ULL,
      0x3F000ULL,
      0x3FFFFULL,
      0xFFFFFFFFFFFFFFFFULL,
      0x0123456789ABCDEFULL,
      0xFEDCBA9876543210ULL,
      uint64_t{7} | (uint64_t{7} << 6) | (uint64_t{7} << 12),
      uint64_t{0} | (uint64_t{31} << 6) | (uint64_t{63} << 12),
      uint64_t{19} | (uint64_t{19} << 6) | (uint64_t{42} << 12),
      uint64_t{62} | (uint64_t{1} << 6) | (uint64_t{62} << 12),
      uint64_t{1} << 63,
  };
  for (uint64_t i = 0; i < 64; ++i) {
    hashes.push_back(SplitMix64Finalizer(i));
  }
  const size_t n = hashes.size();
  std::vector<uint64_t> expected(n, 0);
  for (size_t i = 0; i < n; ++i) {
    expected[i] = BlockedBloomRuntimeFilter::WordMask(hashes[i]);
  }

  for (const uint8_t w : {uint8_t{1}, uint8_t{4}, uint8_t{8}}) {
    const std::string fn_name = "bloom_mask_w" + std::to_string(w);
    LambSsaBuilder b(fn_name, SsaType::Void(), "tl_bloom");
    b.Program().is_explicit_simd = w > 1;
    const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
    const uint8_t a_out = b.AddAliasDomain("out", /*readonly=*/false);
    const SsaValueId p_in = b.AddParam(SsaParam{.name = "in",
                                                .type = SsaType::Ptr(a_in),
                                                .noalias = true,
                                                .readonly = true});
    const SsaValueId p_out = b.AddParam(SsaParam{.name = "out",
                                                 .type = SsaType::Ptr(a_out),
                                                 .noalias = true,
                                                 .writeonly = true});
    const SsaValueId p_n =
        b.AddParam(SsaParam{.name = "n", .type = SsaType::I64()});

    const SsaValueId zero = b.ConstI64(0);
    auto lh = b.BeginLoop(SsaRegionKind::kLoopVec, "mask", zero, p_n, {}, w);
    const SsaValueId hv = b.LoadAt(p_in, lh.iv, SsaType::U64(w));
    const SsaValueId mv = b.BloomWordMask(hv);
    b.StoreAt(p_out, lh.iv, mv);
    b.EndLoop(lh, {});
    b.Return();

    auto mod = CompileLambSsaModule(
        std::move(b).Finish(), jit_detail::JitCompileTier::kTierA, fn_name);
    ASSERT_TRUE(mod.Valid()) << fn_name;
    using Fn = void (*)(const uint64_t*, uint64_t*, int64_t);
    auto fn = reinterpret_cast<Fn>(mod.Address(fn_name));
    ASSERT_NE(fn, nullptr);

    std::vector<uint64_t> actual(n, 0);
    fn(hashes.data(), actual.data(), static_cast<int64_t>(n));
    EXPECT_EQ(actual, expected) << "w=" << static_cast<int>(w);
  }
}

TEST(LambSsaTest, CompressStoreDoesNotTagEarlierUntaggedCompressStore) {
  if (!LambSsaJitEnabled()) GTEST_SKIP() << "LLVM JIT disabled";

  LambSsaBuilder b("cs_alias_fn", SsaType::I64(), "tl_cs_alias");
  const uint8_t a_in = b.AddAliasDomain("in", /*readonly=*/true);
  const uint8_t a_dst1 = b.AddAliasDomain("dst1", /*readonly=*/false);
  const SsaValueId p_in = b.AddParam(SsaParam{.name = "in",
                                              .type = SsaType::Ptr(a_in),
                                              .noalias = true,
                                              .readonly = true});
  const SsaValueId p_dst0 = b.AddParam(SsaParam{.name = "dst0",
                                                .type = SsaType::Ptr(),
                                                .noalias = false,
                                                .writeonly = false});
  const SsaValueId p_dst1 = b.AddParam(SsaParam{.name = "dst1",
                                                .type = SsaType::Ptr(a_dst1),
                                                .noalias = true,
                                                .writeonly = true});
  const SsaValueId p_thr =
      b.AddParam(SsaParam{.name = "thr", .type = SsaType::I64()});

  const SsaValueId zero = b.ConstI64(0);
  const SsaValueId v = b.LoadAt(p_in, zero, SsaType::I64(4));
  const SsaValueId mask = b.ICmp(SsaCmpPred::kSGt, v, b.Splat(p_thr, 4));
  const SsaValueId c0 =
      b.CompressStore(p_dst0, zero, v, mask, /*exact_bounds=*/true);
  const SsaValueId c1 =
      b.CompressStore(p_dst1, zero, v, mask, /*exact_bounds=*/true);
  const SsaValueId c2 =
      b.CompressStore(p_dst1, c1, v, mask, /*exact_bounds=*/false);
  b.Return(b.Add(c0, c2));

  SsaIrDumpCapture dump;
  auto mod = CompileLambSsaModule(
      std::move(b).Finish(), jit_detail::JitCompileTier::kTierA, "cs_alias_ub");
  ASSERT_TRUE(mod.Valid());

  std::string pre_ll;
  for (const auto& entry : std::filesystem::directory_iterator(dump.dir)) {
    const auto name = entry.path().filename().string();
    if (name.starts_with("cs_alias_ub") && name.ends_with(".pre.ll")) {
      std::ifstream ifs(entry.path());
      std::ostringstream oss;
      oss << ifs.rdbuf();
      pre_ll = oss.str();
      break;
    }
  }
  ASSERT_FALSE(pre_ll.empty());
  std::vector<std::string> cs_calls;
  std::istringstream iss(pre_ll);
  for (std::string line; std::getline(iss, line);) {
    if (line.find("call void @llvm.masked.compressstore") !=
        std::string::npos) {
      cs_calls.push_back(std::move(line));
    }
  }
  ASSERT_EQ(cs_calls.size(), 2U) << pre_ll;
  EXPECT_EQ(cs_calls[0].find("!alias.scope"), std::string::npos) << cs_calls[0];
  EXPECT_EQ(cs_calls[0].find("!noalias"), std::string::npos) << cs_calls[0];
  EXPECT_NE(cs_calls[1].find("!alias.scope"), std::string::npos) << cs_calls[1];

  using Fn = int64_t (*)(const int64_t*, int64_t*, int64_t*, int64_t);
  auto fn = reinterpret_cast<Fn>(mod.Address("cs_alias_fn"));
  ASSERT_NE(fn, nullptr);
  const std::array<int64_t, 4> in{1, 10, 3, 20};
  std::array<int64_t, 4> dst0{0, 0, 0, 0};
  std::array<int64_t, 8> dst1{0, 0, 0, 0, 0, 0, 0, 0};
  EXPECT_EQ(fn(in.data(), dst0.data(), dst1.data(), 5), 6);
  EXPECT_EQ(dst0[0], 10);
  EXPECT_EQ(dst0[1], 20);
  EXPECT_EQ(dst1[0], 10);
  EXPECT_EQ(dst1[1], 20);
  EXPECT_EQ(dst1[2], 10);
  EXPECT_EQ(dst1[3], 20);
}

}  // namespace
}  // namespace tinylamb
