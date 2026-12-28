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

}  // namespace
}  // namespace tinylamb
