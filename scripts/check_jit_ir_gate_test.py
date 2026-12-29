#!/usr/bin/env python3
#
# Copyright 2026 KUMAZAKI Hiroki
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
"""Unit tests for scripts/check_jit_ir_gate.py."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest import mock

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
  sys.path.insert(0, str(SCRIPT_DIR))

import check_jit_ir_gate as jg  # noqa: E402


def _make_corpus(
    label: str = "default",
    *,
    ss_files: int = 10,
    ss_vec: int = 6,
    ga_files: int = 4,
    ga_simd: int = 2,
    hot_rsp_ratio: float = 0.02,
    has_avx512f: bool = True,
    dead: int = 0,
    stats_files: int = 1,
    **total_overrides,
) -> dict:
  totals = {
      "modules": ss_files + ga_files,
      "pre_modules": ss_files + ga_files,
      "vec_files": ss_vec + ga_simd,
      "fmf_violations": 0,
      "inttoptr_pre": 0,
      "inttoptr_post": 0,
      "ptrtoint_pre": 0,
      "ptrtoint_post": 0,
      "alloca_post": 0,
      "with_overflow_post": 0,
      "masked_io_post": 0,
      "compressstore_post": 1,
      "bm_scan_pre": 0,
      "bm_scan_labels": 0,
      "bm_scan_b": 0,
      "null_rmw_hot": 0,
      "deref_pre": 4,
      "deref_post": 4,
      "deref_drop": 0,
      "deref_dropped_modules": 0,
      "ltext_files": 0,
      "total_insns": 200,
      "hot_insns": 200,
      "hot_rsp_refs": int(round(200 * hot_rsp_ratio)),
      "movabs_total": 2,
      "movabs_relocs": 0,
      "abs64_relocs": 0,
      "idiv": 0,
      "udiv": 0,
      "vpcompress": 2,
      "zmm_insns": 10,
      "ymm_insns": 0,
      "neon_insns": 0,
  }
  totals.update(total_overrides)
  return {
      "label": label,
      "dump_dir": "/tmp/fake",
      "target_cpu": "icelake-server",
      "has_avx512f": has_avx512f,
      "obj_files_seen": 1,
      "obj_files_parsed": 1,
      "scalar_stage_files": ss_files,
      "scalar_stage_vec_files": ss_vec,
      "scalar_stage_vec_pct": (100.0 * ss_vec / ss_files) if ss_files else None,
      "group_agg_files": ga_files,
      "group_agg_simd_files": ga_simd,
      "hot_rsp_ratio": hot_rsp_ratio,
      "hot_rsp_max_ratio": hot_rsp_ratio,
      "worst_hot_fns": [],
      "const_div_ir_idiv": 0,
      "deref_drop_pct": 0.0,
      "totals": totals,
      "by_tag": {},
      "jit_stats": {
          "files_read": stats_files,
          "kernel_records": 2,
          "dead_compile_count": dead,
          "dead_compiles": [
              {"name": f"k-{i}", "tag": "t", "tier": "A", "compiled": 1, "executed": 0}
              for i in range(dead)
          ],
          "compile_ms": {"count": 0, "stages_ms": {}},
      },
      "mca": [],
  }


class CheckJitIrGateTest(unittest.TestCase):

  def test_parse_ir_fmf_null_rmw_bm_scan_and_deref(self):
    pre_ir = """
define internal i64 @tinylamb_scalar_stage_inner(ptr dereferenceable(8) %a, ptr dereferenceable(8) %b) {
entry:
  ret i64 0
}
"""
    post_ir = """
define i64 @tinylamb_scalar_stage(ptr %out_nulls, i64 %i, double %x, double %y) #0 {
entry:
  %s = fadd nnan reassoc double %x, %y
  %ok = fadd nnan double %x, %y
  %v = add <8 x i64> zeroinitializer, zeroinitializer
  %p = inttoptr i64 %i to ptr
  %wi = lshr i64 %i, 6
  %wp = getelementptr inbounds nuw [8 x i8], ptr %out_nulls, i64 %wi
  %cur = load i64, ptr %wp, align 8
  %nxt = or i64 %cur, 1
  store i64 %nxt, ptr %wp, align 8
  %q = srem i64 %i, 4
  br label %bm.scan.b
bm.scan.b:
  ret i64 %q
}
attributes #0 = { "target-cpu"="icelake-server" "target-features"="+avx512f,+avx512vl" }
"""

    m_stage = jg.parse_ir_module("tinylamb_scalar_stage", post_ir, pre_ir)
    m_ga = jg.parse_ir_module("tinylamb_group_agg", post_ir, pre_ir)

    self.assertTrue(m_stage["post_vec"])
    self.assertEqual(m_stage["fmf_post"], 1)
    self.assertEqual(m_stage["inttoptr_pre"], 0)
    self.assertEqual(m_stage["inttoptr_post"], 1)
    self.assertEqual(m_stage["bm_scan_labels"], 1)
    self.assertEqual(m_stage["null_rmw_hot"], 1)
    self.assertEqual(m_ga["null_rmw_hot"], 0)
    self.assertEqual(m_stage["deref_pre"], 2)
    self.assertEqual(m_stage["deref_post"], 0)
    self.assertEqual(m_stage["deref_drop"], 2)
    self.assertEqual(m_stage["deref_dropped_module"], 1)
    self.assertTrue(m_stage["has_const_div_ir"])
    self.assertTrue(m_stage["has_avx512f"])

  def test_di17_observability_counters_and_fmf_hardening(self):
    pre_ir = """
define i64 @tinylamb_scalar_stage(ptr nonnull align 8 %a) #0 {
entry:
  %x = load i64, ptr %a, !range !0
  ret i64 %x
}
attributes #0 = { "fp-contract"="fast-honor-pragmas" }
!0 = !{i64 0, i64 10}
"""
    post_ir = """
define i64 @tinylamb_scalar_stage(ptr %a, i64 %i, double %d) personality ptr @__gxx_personality_v0 {
entry:
  %slot = alloca i64, align 8
  %v = invoke contract double @foo(double %d) to label %ok unwind label %lp
ok:
  %fma = call double @llvm.fma.f64(double %v, double %d, double %d)
  %bi = lshr i64 %i, 3
  %bp = getelementptr inbounds i8, ptr %a, i64 %bi
  %old = load i8, ptr %bp, align 1
  store i8 %old, ptr %bp, align 1
  ret i64 0
lp:
  landingpad { ptr, i32 } cleanup
  ret i64 1
}
"""
    plain_unvec = """
define i64 @tinylamb_scalar_stage(i64 %i) {
entry:
  %s = alloca i64, align 8
  ret i64 %i
}
"""

    m = jg.parse_ir_module("tinylamb_scalar_stage", post_ir, pre_ir)
    self.assertEqual(m["fmf_pre"], 1)
    self.assertEqual(m["fmf_post"], 2)
    self.assertEqual(m["nonnull_drop"], 1)
    self.assertEqual(m["align_drop"], 1)
    self.assertEqual(m["range_md_drop"], 1)
    self.assertEqual(m["exp_fn_attr_drops"], 3)
    self.assertEqual(m["null_rmw_hot"], 1)
    self.assertEqual(m["hot_alloca_post"], 1)

    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_scalar_stage-0.ll").write_text(plain_unvec)
      (d / "tinylamb_scalar_stage-1.ll").write_text(plain_unvec)
      res = jg.analyze_dump_dir("sql", d)

    self.assertEqual(res["totals"]["duplicate_post_modules"], 1)
    self.assertEqual(res["totals"]["zero_call_unvec_scalar_stage_modules"], 2)
    self.assertEqual(res["totals"]["hot_non_tier_d_alloca"], 2)

  def test_null_rmw_matches_inlined_llvm23_labels_and_skips_cold_fn(self):
    post_ir = """
define i64 @tinylamb_scalar_stage() {
entry:
  br label %vn.z.f5.i
vn.z.f5.i:
  br label %nb.z.m39.i
nb.z.m39.i:
  ret i64 0
}
define i64 @tinylamb_scalar_stage_warm() {
nb.z.f.i:
  ret i64 0
}
"""

    m = jg.parse_ir_module("tinylamb_scalar_stage", post_ir)

    self.assertEqual(m["null_rmw_hot"], 2)

  def test_deref_preserved_via_assume_bundle_no_double_count(self):
    pre_ir = """
define internal void @inner(ptr dereferenceable(64) %p) {
  call void @llvm.assume(i1 true) [ "dereferenceable"(ptr %p, i64 64) ]
  ret void
}
"""
    post_ir = """
define void @outer(ptr %p) {
  call void @llvm.assume(i1 true) [ "dereferenceable"(ptr %p, i64 64) ]
  ret void
}
"""

    m = jg.parse_ir_module("tinylamb_scalar_stage", post_ir, pre_ir)

    self.assertEqual(m["deref_pre"], 1)
    self.assertEqual(m["deref_post"], 1)
    self.assertEqual(m["deref_drop"], 0)
    self.assertEqual(m["deref_dropped_module"], 0)

  def test_parse_objdump_distinguishes_movabs_imm_from_reloc_and_cold_fn(self):
    disasm = """
foo.o:	file format elf64-x86-64

Disassembly of section .ltext:

0000000000000000 <tinylamb_scalar_stage_hot$tl0>:
       0: 48 b9 ab aa aa aa aa aa aa aa\tmovabsq\t$-0x5555555555555555, %rcx # imm
       a: 48 b8 00 00 00 00 00 00 00 00\tmovabsq\t$0x0, %rax
\t\t000000000000000c:  R_X86_64_64\tTinylambExactAddBits
      14: 48 8b 44 24 08               \tmovq\t0x8(%rsp), %rax
      19: 62 f2 7d 49 8b 07            \tvpcompressd\t%zmm0, (%rdi) {%k1}
      1f: 48 f7 f9                     \tidivq\t%rcx

0000000000000030 <tinylamb_scalar_stage_cold$tl0>:
      30: 48 8b 44 24 10               \tmovq\t0x10(%rsp), %rax
      35: 48 8b 44 24 18               \tmovq\t0x18(%rsp), %rax
"""

    om = jg.parse_objdump_text(disasm)

    self.assertTrue(om["has_ltext"])
    self.assertEqual(om["movabs_total"], 2)
    self.assertEqual(om["movabs_relocs"], 1)
    self.assertEqual(om["hot_insns"], 5)
    self.assertEqual(om["hot_rsp_refs"], 1)
    self.assertEqual(om["total_insns"], 7)
    self.assertEqual(om["vpcompress"], 1)
    self.assertEqual(om["idiv"], 1)
    self.assertEqual(om["zmm_insns"], 1)
    self.assertTrue(om["has_simd"])

  def test_load_jit_stats_json_and_jsonl_and_q13b(self):
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {
                      "name": "tinylamb_scalar_stage-0",
                      "tag": "tinylamb_scalar_stage",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 5,
                      "compile_us": {
                          "tm": 50,
                          "ir_build": 100,
                          "verify": 500,
                          "middle_end": 200,
                          "backend": 100,
                          "jitlink": 50,
                          "total": 1000,
                      },
                  }
              ],
          }),
          encoding="utf-8",
      )
      (d / "jit_stats-2.jsonl").write_text(
          json.dumps({
              "name": "tinylamb_fused_sum_double-1",
              "tag": "tinylamb_fused_sum_double",
              "tier": "B",
              "compiled": 1,
              "executed": 0,
              "compile_us": {"total": 2000},
          })
          + "\n",
          encoding="utf-8",
      )

      st = jg.load_jit_stats([d / "jit_stats-1.json", d / "jit_stats-2.jsonl"])

      self.assertEqual(st["files_read"], 2)
      self.assertEqual(st["kernel_records"], 2)
      self.assertEqual(st["dead_compile_count"], 1)
      self.assertEqual(st["dead_compiles"][0]["name"], "tinylamb_fused_sum_double-1")
      self.assertTrue(st["q13b_verify_relax_candidate"])
      self.assertAlmostEqual(
          st["compile_ms_by_tier"]["A"]["stages_ms"]["verify"]["pct_of_total"],
          50.0,
      )

  def test_evaluate_gate_g0_vs_g1_vs_g2_and_baseline(self):
    g0_ok = _make_corpus(
        ss_files=10,
        ss_vec=3,
        ga_files=4,
        ga_simd=0,
        hot_rsp_ratio=0.20,
        inttoptr_post=4,
        deref_drop=2,
        deref_dropped_modules=1,
        ltext_files=1,
        movabs_relocs=3,
        vpcompress=0,
    )
    base = {
        "corpora": {
            "default": _make_corpus(hot_rsp_ratio=0.25, inttoptr_post=6),
        },
        "memory_effects_unknown": {"total": 17},
    }
    me_g0 = {"total": 5, "unjustified": 5}

    f_g0, _ = jg.evaluate_gate("G0", {"default": g0_ok}, me_g0, baseline=base)
    f_g1, _ = jg.evaluate_gate("G1", {"default": g0_ok}, me_g0)
    f_g2_clean, _ = jg.evaluate_gate(
        "G2",
        {"default": _make_corpus(ga_simd=0)},
        {"total": 0, "unjustified": 0},
    )
    f_missing_stats, _ = jg.evaluate_gate(
        "G0",
        {"default": _make_corpus(stats_files=0)},
        {"total": 0, "unjustified": 0},
    )
    f_dead, _ = jg.evaluate_gate(
        "G0",
        {"sql": _make_corpus(label="sql", dead=1)},
        {"total": 0, "unjustified": 0},
    )

    self.assertEqual(f_g0, [])
    self.assertTrue(any("inttoptr" in e for e in f_g1))
    self.assertTrue(any("dereferenceable" in e for e in f_g1))
    self.assertTrue(any(".ltext" in e for e in f_g1))
    self.assertTrue(any("movabs" in e for e in f_g1))
    self.assertTrue(any("(%rsp)" in e for e in f_g1))
    self.assertTrue(any("vec_files" in e for e in f_g1))
    self.assertTrue(any("vpcompress" in e for e in f_g1))
    self.assertTrue(any("MemoryEffects::unknown" in e for e in f_g1))
    self.assertEqual(len(f_g2_clean), 1)
    self.assertIn("group_agg SIMD", f_g2_clean[0])
    self.assertTrue(any("missing jit_stats" in e for e in f_missing_stats))
    self.assertTrue(any("compiled>0 && executed==0" in e for e in f_dead))

  def test_scan_memory_effects_unknown_ignores_comments_and_tests(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      (root / "expression").mkdir()
      (root / "expression" / "jit.cpp").write_text(
          "// MemoryEffects::unknown()\n"
          "auto x = llvm::MemoryEffects::unknown();\n",
          encoding="utf-8",
      )
      (root / "expression" / "jit_test.cpp").write_text(
          "auto y = llvm::MemoryEffects::unknown();\n",
          encoding="utf-8",
      )

      res = jg.scan_memory_effects_unknown(root)

      self.assertEqual(res["total"], 1)
      self.assertEqual(res["by_file"], {"expression/jit.cpp": 1})

  def test_struct_define_null_rmw_and_jsonl_merge_and_fail_closed(self):
    ir = (
        "define { i64, i1 } @hot_ts128({ ptr, i64 } %s, ptr %bm, i64 %i) {\n"
        "entry:\n"
        "  %w = lshr i64 %i, 6\n"
        "  %p = getelementptr inbounds i64, ptr %bm, i64 %w\n"
        "  %old = load i64, ptr %p\n"
        "  %new = or i64 %old, 1\n"
        "  store i64 %new, ptr %p\n"
        "  ret { i64, i1 } zeroinitializer\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      jl = root / "jit_stats-1.jsonl"
      jl.write_text(
          '{"name":"k-1","tier":"A","compiled":1,"executed":0,"compile_us":{"verify":100,"total":500}}\n'
          '{"name":"k-1","tier":"A","compiled":0,"executed":3}\n'
          '{"name":"k-2","tier":"A","compiled":1,"executed":0}\n',
          encoding="utf-8",
      )
      d1 = root / "d1"
      d2 = root / "d2"
      d1.mkdir()
      d2.mkdir()

      ir_m = jg.parse_ir_module("tinylamb_scalar_stage", ir)
      stats = jg.load_jit_stats([jl])
      no_obj = _make_corpus()
      no_obj["obj_files_seen"] = 0
      no_obj["obj_files_parsed"] = 0
      f_no_obj, _ = jg.evaluate_gate("G1", {"default": no_obj}, {"total": 0, "unjustified": 0})
      f_bm_pre, _ = jg.evaluate_gate(
          "G0", {"default": _make_corpus(bm_scan_pre=1)}, {"total": 0, "unjustified": 0}
      )
      rsp_c = _make_corpus(hot_rsp_ratio=0.02)
      rsp_c["hot_rsp_max_ratio"] = 0.12
      rsp_c["worst_hot_fns"] = [
          {"name": "tiny_fn", "insns": 4, "rsp_ratio": 0.50},
          {"name": "real_hot", "insns": 40, "rsp_ratio": 0.12},
      ]
      f_rsp, _ = jg.evaluate_gate(
          "G1",
          {"default": rsp_c},
          {"total": 0, "unjustified": 0},
          strict_per_fn_rsp=True,
      )
      rc_multi = jg.main([
          "--dump-dir", f"a={d1}",
          "--dump-dir", f"b={d2}",
          "--stats", str(jl),
          "--skip-source-scan",
      ])

    self.assertGreaterEqual(ir_m["null_rmw_hot"], 1)
    self.assertEqual(stats["dead_compile_count"], 1)
    self.assertEqual(stats["dead_compiles"][0]["name"], "k-2")
    self.assertTrue(any("0 .o object files" in e for e in f_no_obj))
    self.assertTrue(any("bm.scan" in e for e in f_bm_pre))
    self.assertTrue(any("real_hot" in e for e in f_rsp))
    self.assertFalse(any("tiny_fn" in e for e in f_rsp))
    self.assertEqual(rc_multi, 2)

  def test_tier_d_excluded_from_g1_hot_rsp_ratio_and_fail_closed(self):
    def _make_disasm(fn_name: str, total: int, rsp_count: int) -> str:
      lines = [
          "m.o:\tfile format elf64-x86-64",
          "",
          "Disassembly of section .text:",
          "",
          f"0000000000000000 <{fn_name}>:",
      ]
      for i in range(total):
        if i < rsp_count:
          lines.append(f"  {i * 4:x}: 48 8b 44 24 08\tmovq\t0x8(%rsp), %rax")
        else:
          lines.append(f"  {i * 4:x}: 48 01 c8\taddq\t%rcx, %rax")
      return "\n".join(lines) + "\n"

    vec_ir = (
        "define void @f(ptr %p) {\n"
        "  %v = load <8 x i64>, ptr %p\n"
        "  store <8 x i64> %v, ptr %p\n"
        "  ret void\n"
        "}\n"
    )
    disasm_by_stem = {
        "tinylamb_scalar_stage-1": _make_disasm("stage_a_hot$tl1", 25, 1),
        "tinylamb_scalar_stage-2": _make_disasm("stage_d_hot$tl2", 25, 10),
        "tinylamb_scalar_stage-3": _make_disasm("stage_collide_hot$tl3", 25, 5),
        "tinylamb_scalar_stage-4": _make_disasm("stage_unmapped_hot$tl4", 25, 0),
        "tinylamb_scalar_stage-5": _make_disasm("stage_d_unk_hot$tl5", 25, 0),
    }

    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      mixed = root / "mixed"
      mixed.mkdir()
      for stem in disasm_by_stem:
        (mixed / f"{stem}.ll").write_text(vec_ir, encoding="utf-8")
        (mixed / f"{stem}.o").write_bytes(b"")
      (mixed / "jit_stats-100.json").write_text(
          json.dumps({
              "pid": 100,
              "kernels": [
                  {"name": "tinylamb_scalar_stage-1", "tier": "A", "compiled": 1, "executed": 1},
                  {"name": "tinylamb_scalar_stage-2", "tier": "D", "compiled": 1, "executed": 1},
                  {"name": "tinylamb_scalar_stage-3", "tier": "D", "compiled": 1, "executed": 1},
                  {"name": "tinylamb_scalar_stage-5", "tier": "D", "compiled": 1, "executed": 1},
              ],
          }),
          encoding="utf-8",
      )
      (mixed / "jit_stats-101.json").write_text(
          json.dumps({
              "pid": 101,
              "kernels": [
                  {"name": "tinylamb_scalar_stage-3", "tier": "A", "compiled": 1, "executed": 1},
                  {"name": "tinylamb_scalar_stage-5", "compiled": 1, "executed": 1},
              ],
          }),
          encoding="utf-8",
      )

      clean = root / "clean"
      clean.mkdir()
      for stem in ("tinylamb_scalar_stage-1", "tinylamb_scalar_stage-2"):
        (clean / f"{stem}.ll").write_text(vec_ir, encoding="utf-8")
        (clean / f"{stem}.o").write_bytes(b"")
      (clean / "jit_stats-200.jsonl").write_text(
          '{"name":"tinylamb_scalar_stage-1","tier":"A","compiled":1,"executed":1}\n'
          '{"name":"tinylamb_scalar_stage-2","tier":"d","compiled":1,"executed":0}\n'
          '{"name":"tinylamb_scalar_stage-2","compiled":0,"executed":2}\n',
          encoding="utf-8",
      )

      only_d = root / "only_d"
      only_d.mkdir()
      (only_d / "tinylamb_scalar_stage-2.ll").write_text(vec_ir, encoding="utf-8")
      (only_d / "tinylamb_scalar_stage-2.o").write_bytes(b"")
      (only_d / "jit_stats-300.json").write_text(
          json.dumps({
              "pid": 300,
              "kernels": [
                  {"name": "tinylamb_scalar_stage-2", "tier": "D", "compiled": 1, "executed": 1},
              ],
          }),
          encoding="utf-8",
      )

      def _fake_objdump(_bin: str, obj_path: Path) -> str:
        return disasm_by_stem[obj_path.stem]

      with mock.patch.object(jg, "_run_objdump", side_effect=_fake_objdump):
        c_mixed = jg.analyze_dump_dir("jit_test", mixed, objdump_bin="fake-objdump")
        c_clean = jg.analyze_dump_dir("jit_test", clean, objdump_bin="fake-objdump")
        c_only_d = jg.analyze_dump_dir("jit_test", only_d, objdump_bin="fake-objdump")

    me_ok = {"total": 0, "unjustified": 0}
    f_mixed_g1, n_mixed_g1 = jg.evaluate_gate("G1", {"jit_test": c_mixed}, me_ok)
    f_clean_g1, n_clean_g1 = jg.evaluate_gate(
        "G1", {"jit_test": c_clean}, me_ok, strict_per_fn_rsp=True
    )
    f_clean_g0, _ = jg.evaluate_gate(
        "G0",
        {"jit_test": c_clean},
        me_ok,
        baseline={"corpora": {"jit_test": {"hot_rsp_ratio": 0.10, "totals": {}}}},
    )
    f_only_d_g1, _ = jg.evaluate_gate("G1", {"jit_test": c_only_d}, me_ok)
    summary = jg.format_summary({
        "gate": "G1",
        "ok": not f_clean_g1,
        "corpora": {"jit_test": c_clean},
        "notes": n_clean_g1,
        "failures": f_clean_g1,
    })

    self.assertEqual(c_mixed["totals"]["tier_d_modules"], 1)
    self.assertEqual(c_mixed["totals"]["tier_d_obj_files"], 1)
    self.assertEqual(c_mixed["totals"]["tier_d_hot_insns"], 25)
    self.assertEqual(c_mixed["totals"]["tier_d_hot_rsp_refs"], 10)
    self.assertEqual(c_mixed["totals"]["opt_hot_insns"], 100)
    self.assertEqual(c_mixed["totals"]["opt_hot_rsp_refs"], 6)
    self.assertEqual(c_mixed["hot_rsp_ratio"], round(16 / 125, 4))
    self.assertEqual(c_mixed["hot_rsp_ratio_non_tier_d"], 0.06)
    self.assertEqual(c_mixed["tier_d_hot_rsp_ratio"], 0.4)
    self.assertEqual(c_mixed["hot_rsp_max_ratio"], 0.4)
    self.assertEqual(c_mixed["hot_rsp_max_ratio_non_tier_d"], 0.2)
    self.assertEqual(c_mixed["worst_hot_fns_non_tier_d"][0]["name"], "stage_collide_hot$tl3")
    self.assertNotIn("tiers_by_name", c_mixed["jit_stats"])
    self.assertTrue(any("6.00%" in e and "excl. Tier D" in e for e in f_mixed_g1))
    self.assertTrue(any("tier_d=40.00%" in n for n in n_mixed_g1))

    self.assertEqual(c_clean["hot_rsp_ratio"], 0.22)
    self.assertEqual(c_clean["hot_rsp_ratio_non_tier_d"], 0.04)
    self.assertEqual(c_clean["tier_d_hot_rsp_ratio"], 0.4)
    self.assertEqual(f_clean_g1, [])
    self.assertTrue(any("10.00% -> 22.00%" in e for e in f_clean_g0))

    self.assertIsNone(c_only_d["hot_rsp_ratio_non_tier_d"])
    self.assertEqual(c_only_d["tier_d_hot_rsp_ratio"], 0.4)
    self.assertTrue(any("all hot-fn instructions belong to diagnostic Tier D" in e for e in f_only_d_g1))

    self.assertIn("rsp=4.0% rsp_tier_d=40.0%(obj=1) rsp_all=22.0%", summary)

    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      jl = root / "jit_stats-400.jsonl"
      jl.write_text(
          '{"name":"tinylamb_scalar_stage-9","tier":"D","compiled":1,"executed":1}\n'
          '{"name":"tinylamb_scalar_stage-9","compiled":1,"executed":1}\n',
          encoding="utf-8",
      )
      _, tiers = jg._load_jit_stats_with_tiers([jl])
    all_cold = _make_corpus(hot_rsp_ratio=0.0, total_insns=50, hot_insns=0, hot_rsp_refs=0)
    all_cold["hot_rsp_ratio"] = None
    all_cold["hot_rsp_ratio_non_tier_d"] = None
    f_all_cold, _ = jg.evaluate_gate("G1", {"jit_test": all_cold}, me_ok)

    self.assertEqual(tiers["tinylamb_scalar_stage-9"], {"D", "UNKNOWN"})
    self.assertTrue(any("0 hot-fn instructions" in e for e in f_all_cold))

  def test_loop_free_exec_single_is_not_expected_to_vectorize(self):
    me_ok = {"total": 0, "unjustified": 0, "sites": []}
    fn = "define i64 @tinylamb_group_agg_exec_single$tl{}(ptr %s, i64 %n) {{\n{}}}\n"
    count_star = (
        "entry:\n"
        "  %c = load i64, ptr %s, align 8\n"
        "  %neg = icmp slt i64 %c, 0\n"
        "  br i1 %neg, label %fallback, label %single.entry\n"
        "single.entry:              ; preds = %entry\n"
        "  %t = add i64 %c, %n\n"
        "  store i64 %t, ptr %s, align 8\n"
        "  br label %fallback\n"
        "fallback:                  ; preds = %entry, %single.entry\n"
        "  %r = phi i64 [ 0, %entry ], [ %n, %single.entry ]\n"
        "  ret i64 %r\n"
    )
    scalar_loop = (
        "entry:\n"
        "  br label %h\n"
        "h:                         ; preds = %l, %entry\n"
        "  %i = phi i64 [ 0, %entry ], [ %j, %l ]\n"
        "  %x = load i64, ptr %s, align 8\n"
        "  %z = icmp eq i64 %x, 0\n"
        "  br i1 %z, label %l, label %d\n"
        "l:                         ; preds = %h\n"
        "  %j = add i64 %i, 1\n"
        "  %c = icmp ult i64 %j, %n\n"
        "  br i1 %c, label %h, label %d\n"
        "d:                         ; preds = %l, %h\n"
        "  ret i64 0\n"
    )

    def analyze(*bodies):
      with tempfile.TemporaryDirectory() as td:
        for k, body in enumerate(bodies):
          (Path(td) / f"tinylamb_group_agg-{k}.ll").write_text(
              fn.format(k, body), encoding="utf-8")
        cand = jg.analyze_dump_dir("adv", Path(td))
      failures, _ = jg.evaluate_gate("G5", {"adv": cand}, me_ok)
      return cand, [e for e in failures if "group_agg SIMD files" in e]

    only_free, f_free = analyze(count_star)
    mixed, f_mixed = analyze(count_star, scalar_loop)

    self.assertEqual(only_free["group_agg_files"], 1)
    self.assertEqual(only_free["group_agg_single_files"], 0)
    self.assertEqual(f_free, [])
    self.assertEqual(mixed["group_agg_single_files"], 1)
    self.assertEqual(len(f_mixed), 1)
    self.assertIn("SIMD files=0/1", f_mixed[0])

    # Anything the check cannot prove loop-free counts as looping.
    self.assertFalse(jg._may_loop(count_star))
    self.assertTrue(jg._may_loop(scalar_loop))
    self.assertTrue(jg._may_loop(
        "entry:\n  %r = call i64 @helper(i64 %n)\n  ret i64 %r\n"))
    self.assertTrue(jg._may_loop(
        "entry:\n  switch i64 %n, label %a [ i64 0, label %entry ]\n"
        "a:\n  ret i64 0\n"))
    self.assertTrue(jg._may_loop("entry:\n  br label %missing\n"))

  def test_group_agg_exec_single_normalized_post_di10a(self):
    me_ok = {"total": 0, "unjustified": 0, "sites": []}
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_group_agg-1.ll").write_text(
          "define i64 @tinylamb_group_agg_exec(ptr %a) {\n  ret i64 0\n}\n",
          encoding="utf-8",
      )
      (d / "tinylamb_group_agg-2.ll").write_text(
          "define i64 @tinylamb_group_agg_exec_single(ptr %a, i64 %n) {\n"
          "entry:\n"
          "  br label %v.h\n"
          "v.h:                       ; preds = %v.h, %entry\n"
          "  %i = phi i64 [ 0, %entry ], [ %j, %v.h ]\n"
          "  %p = getelementptr i64, ptr %a, i64 %i\n"
          "  %v = load <8 x i64>, ptr %p, align 8\n"
          "  %j = add i64 %i, 8\n"
          "  %c = icmp ult i64 %j, %n\n"
          "  br i1 %c, label %v.h, label %v.d\n"
          "v.d:                       ; preds = %v.h\n"
          "  ret i64 0\n}\n",
          encoding="utf-8",
      )
      cand = jg.analyze_dump_dir("tpcds", d)

    old_base = {
        "corpora": {
            "tpcds": _make_corpus("tpcds", ga_files=16, ga_simd=3),
        },
        "memory_effects_unknown": me_ok,
    }
    f_vs_old, n_vs_old = jg.evaluate_gate(
        "G5", {"tpcds": cand}, me_ok, baseline=old_base
    )
    reg_base = {
        "corpora": {
            "tpcds": {
                **_make_corpus("tpcds", ga_files=4, ga_simd=2),
                "group_agg_single_files": 2,
                "group_agg_single_simd_files": 2,
            }
        },
        "memory_effects_unknown": me_ok,
    }
    cand_reg = {
        **cand,
        "group_agg_single_files": 2,
        "group_agg_single_simd_files": 1,
    }
    f_reg, _ = jg.evaluate_gate(
        "G3", {"tpcds": cand_reg}, me_ok, baseline=reg_base
    )
    cand_zero = {
        **cand,
        "group_agg_single_files": 1,
        "group_agg_single_simd_files": 0,
    }
    f_zero, _ = jg.evaluate_gate("G2", {"tpcds": cand_zero}, me_ok)
    cand_none = {
        **cand,
        "group_agg_single_files": 0,
        "group_agg_single_simd_files": 0,
    }
    f_none, n_none = jg.evaluate_gate("G5", {"tpcds": cand_none}, me_ok)
    f_none_vs_reg, _ = jg.evaluate_gate(
        "G3", {"tpcds": cand_none}, me_ok, baseline=reg_base
    )

    self.assertEqual(cand["group_agg_files"], 2)
    self.assertEqual(cand["group_agg_simd_files"], 1)
    self.assertEqual(cand["group_agg_single_files"], 1)
    self.assertEqual(cand["group_agg_single_simd_files"], 1)
    self.assertEqual(cand["group_agg_single_simd_pct"], 100.0)
    self.assertFalse(any("group_agg" in e for e in f_vs_old))
    self.assertTrue(any("pre-DI-10a" in n for n in n_vs_old))
    self.assertTrue(any("_exec_single SIMD ratio regressed" in e for e in f_reg))
    self.assertTrue(any("compiled _exec_single modules" in e for e in f_zero))
    self.assertFalse(any("group_agg" in e for e in f_none))
    self.assertTrue(any("lazy DI-10a split" in n for n in n_none))
    self.assertTrue(
        any("_exec_single modules dropped to 0" in e for e in f_none_vs_reg)
    )

  def test_g4_no_licm_not_null_memset_and_reduce_sel_fallback(self):
    bad_no_licm_pre = """
define i64 @tinylamb_scalar_stage(ptr readonly %0) #0 {
entry:
  br label %simd.hot.b
simd.hot.b:
  call void @llvm.memset.p0.i64(ptr %0, i8 0, i64 64, i1 false)
  br label %simd.hot.b, !llvm.loop !0
}
attributes #0 = { "tinylamb.no_licm" }
!0 = distinct !{!0, !1}
!1 = !{!"llvm.licm.disable"}
"""
    clean_hot_post = """
define i64 @tinylamb_scalar_stage(ptr readonly %0) {
entry:
  br label %simd.hot.b
simd.hot.b:
  %v = add <8 x i64> zeroinitializer, zeroinitializer
  ret i64 0
}
"""
    bad_rsel_post = """
define i64 @tinylamb_reduce_stage(ptr readonly %0, i64 %1, i64 %2) {
entry:
  %c = icmp ne i64 %1, 0
  br i1 %c, label %r.sel, label %r.dns
r.sel:
  %r = tail call i64 @tinylamb_reduce_stage_gen(ptr %0, i64 %1, i64 %2)
  ret i64 %r
r.dns:
  %v = add <8 x i64> zeroinitializer, zeroinitializer
  ret i64 0
}
"""
    good_rsel_post = bad_rsel_post.replace(
        "@tinylamb_reduce_stage_gen", "@tinylamb_reduce_stage_sel"
    )
    slice_rsel_post = (
        bad_rsel_post
        + "\ndeclare i64 @TinylambCompareText(ptr, ptr)\n"
    )

    m_bad = jg.parse_ir_module(
        "tinylamb_scalar_stage", bad_no_licm_pre, bad_no_licm_pre
    )
    m_clean = jg.parse_ir_module(
        "tinylamb_scalar_stage", clean_hot_post, clean_hot_post
    )
    m_rsel_bad = jg.parse_ir_module("tinylamb_reduce_stage", bad_rsel_post)
    m_rsel_good = jg.parse_ir_module("tinylamb_reduce_stage", good_rsel_post)
    m_rsel_slice = jg.parse_ir_module("tinylamb_reduce_stage", slice_rsel_post)

    self.assertEqual(m_bad["no_licm_fn_count"], 1)
    self.assertEqual(m_bad["not_null_memset_count"], 1)
    self.assertEqual(m_clean["no_licm_fn_count"], 0)
    self.assertEqual(m_clean["not_null_memset_count"], 0)
    self.assertEqual(m_rsel_bad["reduce_sel_scalar_fallback"], 1)
    self.assertEqual(m_rsel_good["reduce_sel_scalar_fallback"], 0)
    self.assertEqual(m_rsel_slice["reduce_sel_scalar_fallback"], 0)

    me_ok = {"total": 0, "unjustified": 0}
    f_bad, _ = jg.evaluate_gate(
        "G1",
        {
            "default": _make_corpus(
                no_licm_fn_count=1,
                not_null_memset_count=2,
                reduce_sel_scalar_fallback_count=1,
            )
        },
        me_ok,
    )
    self.assertTrue(any("no_licm_fn_count=1" in e for e in f_bad))
    self.assertTrue(any("not_null_memset_count=2" in e for e in f_bad))
    self.assertTrue(any("reduce_sel_scalar_fallback_count=1" in e for e in f_bad))

  def test_g4_hot_loop_invariant_reload_detector(self):
    bad_ir = """
define i64 @tinylamb_reduce_stage(ptr nonnull readonly align 8 captures(none) dereferenceable(392) %0, i64 %1) {
entry:
  br label %r.vec.b
common.ret:
  ret i64 0
r.vec.b:
  %i = phi i64 [ 0, %entry ], [ %nxt, %r.vec.b ]
  %p = getelementptr inbounds nuw i8, ptr %0, i64 328
  %w = load i32, ptr %p, align 4
  %dp = getelementptr inbounds [8 x i8], ptr %0, i64 %i
  %dv = load <8 x i64>, ptr %dp, align 8
  %nxt = add nuw i64 %i, 8
  %c = icmp ult i64 %nxt, %1
  br i1 %c, label %r.vec.b, label %common.ret
}
"""
    good_ir = """
define i64 @tinylamb_reduce_stage(ptr nonnull readonly align 8 captures(none) dereferenceable(392) %0, i64 %1) {
entry:
  %p = getelementptr inbounds nuw i8, ptr %0, i64 328
  %w = load i32, ptr %p, align 4
  br label %r.vec.b
common.ret:
  ret i64 0
r.vec.b:
  %i = phi i64 [ 0, %entry ], [ %nxt, %k5b.ok ]
  %dp = getelementptr inbounds [8 x i8], ptr %0, i64 %i
  %dv = load <8 x i64>, ptr %dp, align 8
  %oow = icmp eq i64 %i, 999
  br i1 %oow, label %k5b.oow, label %k5b.ok
k5b.oow:
  %mp = getelementptr inbounds nuw i8, ptr %0, i64 48
  %mb = load ptr, ptr %mp, align 8
  br label %k5b.ok
k5b.ok:
  %nxt = add nuw i64 %i, 8
  %c = icmp ult i64 %nxt, %1
  br i1 %c, label %r.vec.b, label %common.ret
}
"""
    m_bad = jg.parse_ir_module("tinylamb_reduce_stage", bad_ir)
    m_good = jg.parse_ir_module("tinylamb_reduce_stage", good_ir)

    self.assertEqual(m_bad["hot_loop_invariant_reloads"], 1)
    self.assertEqual(m_good["hot_loop_invariant_reloads"], 0)

    f_inv, _ = jg.evaluate_gate(
        "G1",
        {"default": _make_corpus(hot_loop_invariant_reloads_stage=2)},
        {"total": 0, "unjustified": 0},
    )
    self.assertTrue(any("hot_loop_invariant_reloads=2" in e for e in f_inv))

  def test_f1_ht_probe_prefetch_inlining_and_require_flags(self):
    good_ir = """
define i64 @tinylamb_ht_probe_pairs(ptr readonly captures(none) %0, i64 %1) {
entry:
  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)
  %v = load <16 x i8>, ptr %0, align 1
  ret i64 0
}
define void @tinylamb_ht_probe_heads(ptr %0, i64 %1) {
entry:
  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)
  ret void
}
"""
    bad_ir = """
define void @tinylamb_ht_probe_heads(ptr %0, i64 %1) {
entry:
  %h = call i64 @tinylamb_hash_helper(i64 %1)
  ret void
}
"""
    m_good = jg.parse_ir_module("tinylamb_ht_probe_stage", good_ir)
    m_bad = jg.parse_ir_module("tinylamb_ht_probe_stage", bad_ir)
    me_ok = {"total": 0, "unjustified": 0}

    self.assertEqual(m_good["ht_probe_fns"], 2)
    self.assertEqual(m_good["ht_probe_prefetch_fns"], 2)
    self.assertEqual(m_good["ht_probe_helper_calls"], 0)
    self.assertEqual(m_good["narrow_lane_vecs"], 1)
    self.assertEqual(m_bad["ht_probe_fns"], 1)
    self.assertEqual(m_bad["ht_probe_prefetch_fns"], 0)
    self.assertEqual(m_bad["ht_probe_helper_calls"], 1)
    self.assertEqual(m_bad["narrow_lane_vecs"], 0)

    ok = _make_corpus(
        ht_probe_fns=2, ht_probe_prefetch_fns=2, ht_probe_rows_executed=100,
        narrow_lane_modules=1,
    )
    f_ok, _ = jg.evaluate_gate(
        "G5", {"sql": ok}, me_ok, require_ht_probe=True,
        require_narrow_lanes=True,
    )
    self.assertFalse([e for e in f_ok if "ht_probe" in e or "narrow" in e])
    bad = _make_corpus(
        ht_probe_fns=1, ht_probe_prefetch_fns=0, ht_probe_helper_calls=1
    )
    f_bad, _ = jg.evaluate_gate("G1", {"sql": bad}, me_ok)
    self.assertTrue(any("without llvm.prefetch=1" in e for e in f_bad))
    self.assertTrue(any("ht_probe helper calls=1" in e for e in f_bad))
    f_g0, _ = jg.evaluate_gate("G0", {"sql": bad}, me_ok)
    self.assertFalse([e for e in f_g0 if "ht_probe" in e])
    none = _make_corpus()
    f_req, _ = jg.evaluate_gate(
        "G5", {"sql": none}, me_ok, require_ht_probe=True,
        require_narrow_lanes=True,
    )
    self.assertTrue(any("--require-ht-probe" in e for e in f_req))
    self.assertTrue(any("--require-narrow-lanes" in e for e in f_req))
    f_unreq, _ = jg.evaluate_gate("G5", {"sql": none}, me_ok)
    self.assertFalse([e for e in f_unreq if "ht_probe" in e or "narrow" in e])

  def test_g4_stage_opt_fire_rate_simd_rows_and_materialization_boundaries(self):
    vec_ss = (
        "define i64 @tinylamb_scalar_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  %v = add <8 x i64> zeroinitializer, zeroinitializer\n"
        "  ret i64 0\n"
        "}\n"
    )
    scalar_ga = (
        "define i64 @tinylamb_group_agg_dense(ptr readonly %0) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
    )
    explain_text = (
        "Pipeline 0: Scan -> Filter -> StageMaterialize -> HashBuild\n"
        "Pipeline 1: Scan -> HashProbe -> GroupAgg\n"
    )

    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      d_ok = root / "ok"
      d_zero = root / "zero"
      d_ok.mkdir()
      d_zero.mkdir()
      exp_path = root / "explain.txt"
      exp_path.write_text(explain_text, encoding="utf-8")

      for d, so in (
          (d_ok, {"unchecked_proven": 0, "unchecked_guarded": 3, "in_range_detected": 0, "pow2_hints": 4}),
          (d_zero, {"unchecked_proven": 0, "unchecked_guarded": 0, "in_range_detected": 0, "pow2_hints": 0}),
      ):
        (d / "tinylamb_scalar_stage-0.ll").write_text(vec_ss, encoding="utf-8")
        (d / "tinylamb_group_agg-1.ll").write_text(scalar_ga, encoding="utf-8")
        (d / "jit_stats-1.json").write_text(
            json.dumps({
                "schema": 1,
                "kernels": [
                    {"name": "tinylamb_scalar_stage-0", "tag": "tinylamb_scalar_stage", "tier": "A", "compiled": 1, "executed": 10, "rows": 7500},
                    {"name": "tinylamb_group_agg-1", "tag": "tinylamb_group_agg", "tier": "A", "compiled": 1, "executed": 5, "rows": 2500},
                ],
                "stage_opt": so,
            }),
            encoding="utf-8",
        )

      c_ok = jg.analyze_dump_dir("sql", d_ok, explain_paths=[exp_path])
      c_zero = jg.analyze_dump_dir("sql", d_zero)

    self.assertEqual(c_ok["simd_executed_row_pct"], 75.0)
    self.assertEqual(c_ok["stage_opt_fire_rate"], 7.0)
    self.assertEqual(c_ok["materialization_boundaries_per_pipeline"], 1.5)
    self.assertEqual(c_zero["stage_opt_fire_rate"], 0.0)
    self.assertIsNone(c_zero["materialization_boundaries_per_pipeline"])

    me_ok = {"total": 0, "unjustified": 0}
    c_zero["obj_files_seen"] = 1
    c_zero["obj_files_parsed"] = 1
    c_zero["totals"]["vpcompress"] = 1
    f_zero, _ = jg.evaluate_gate("G1", {"sql": c_zero}, me_ok)
    c_ok["obj_files_seen"] = 1
    c_ok["obj_files_parsed"] = 1
    c_ok["totals"]["vpcompress"] = 1
    f_ok, _ = jg.evaluate_gate("G1", {"sql": c_ok}, me_ok)
    summary = jg.format_summary({
        "gate": "G1",
        "ok": not f_ok,
        "corpora": {"sql": c_ok},
        "notes": [],
        "failures": f_ok,
    })

    self.assertTrue(any("stage_opt_fire_rate=0.0" in e for e in f_zero))
    self.assertFalse(any("stage_opt_fire_rate" in e for e in f_ok))
    self.assertIn("simd_rows=75.0%", summary)
    self.assertIn("stage_opt_rate=7.00", summary)
    self.assertIn("mat_bounds=1.50", summary)

  def test_explain_materialization_boundaries_reflects_fused_reduce_stages(self):
    fused_q1_q2 = (
        '["HighIR %2 op=reduce fused_reduce=stage(domains=2,scan=4,filter=1,project=1,agg=1)"]\n'
        '["Pipeline: Stage 0 (StreamAggregate): FullScan: lineitem -> StreamAggregate | '
        'Stage 1 (Output): StreamAggregateOutput -> Projection -> Output '
        'dop=8 fused_reduce_stages=1 selection_compactions=0"]\n'
        '["Runtime: HashAggregate: [k] {SUM(v)}"]\n'
        '["Pipeline: Stage 0 (HashAggregate): FullScan: lineitem -> HashAggregate | '
        'Stage 1 (BufferedSort): HashAggregateOutput -> BufferedSort | '
        'Stage 2 (Output): BufferedSortOutput -> Projection -> Output '
        'dop=8 fused_reduce_stages=1 selection_compactions=0"]\n'
    )
    unfused_q2 = (
        '["Pipeline: Stage 0 (HashAggregate): FullScan: lineitem -> HashAggregate | '
        'Stage 1 (BufferedSort): HashAggregateOutput -> BufferedSort | '
        'Stage 2 (Output): BufferedSortOutput -> Projection -> Output '
        'dop=8 fused_reduce_stages=0 selection_compactions=4"]\n'
    )
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      p_fused = root / "fused.txt"
      p_unfused = root / "unfused.txt"
      p_fused.write_text(fused_q1_q2, encoding="utf-8")
      p_unfused.write_text(unfused_q2, encoding="utf-8")
      fused_info = jg.parse_explain_materialization_boundaries([p_fused])
      unfused_info = jg.parse_explain_materialization_boundaries([p_unfused])

    self.assertEqual(fused_info["pipelines"], 5)
    self.assertEqual(fused_info["fused_reduce_stages"], 2)
    self.assertEqual(fused_info["materialization_boundaries"], 1)
    self.assertEqual(fused_info["materialization_boundaries_per_pipeline"], 0.2)
    self.assertEqual(unfused_info["pipelines"], 3)
    self.assertEqual(unfused_info["fused_reduce_stages"], 0)
    self.assertEqual(unfused_info["materialization_boundaries"], 3)
    self.assertEqual(unfused_info["materialization_boundaries_per_pipeline"], 1.0)
    self.assertLess(
        fused_info["materialization_boundaries_per_pipeline"],
        unfused_info["materialization_boundaries_per_pipeline"],
    )

  def test_stage3_encoded_window_sort_and_zero_probe_fallback_gates(self):
    ht_ir = """
define i64 @tinylamb_ht_probe_first_hit$tl0(ptr readonly %0) {
entry:
  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)
  ret i64 0
}
define i64 @tinylamb_ht_probe_singleton$tl0(ptr readonly %0) {
entry:
  ret i64 0
}
define void @tinylamb_ht_build_flat16$tl0(ptr %0) {
entry:
  call void @llvm.prefetch.p0(ptr %0, i32 1, i32 1, i32 1)
  ret void
}
"""
    enc_ir = """
define i64 @tinylamb_encoded_stage$tl1(ptr readonly %0) {
entry:
  %v = load <32 x i8>, ptr %0, align 1
  ret i64 0
}
"""
    win_ir = """
define void @tinylamb_win_boundary_mask$tl2(ptr readonly %0) {
entry:
  %v = load <16 x i8>, ptr %0, align 1
  ret void
}
"""
    sort_ir = """
define void @tinylamb_sort_norm_cols$tl3(ptr readonly %0) {
entry:
  %v = add <8 x i64> zeroinitializer, zeroinitializer
  ret void
}
"""
    m_ht = jg.parse_ir_module("tinylamb_ht_probe_stage", ht_ir)
    m_enc = jg.parse_ir_module("tinylamb_encoded_stage", enc_ir)
    m_win = jg.parse_ir_module("tinylamb_window_stage", win_ir)
    m_sort = jg.parse_ir_module("tinylamb_sort_stage", sort_ir)

    self.assertEqual(m_ht["ht_probe_fns"], 3)
    self.assertEqual(m_ht["ht_probe_prefetch_req_fns"], 2)
    self.assertEqual(m_ht["ht_probe_prefetch_fns"], 2)
    self.assertEqual(m_ht["ht_probe_helper_calls"], 0)
    self.assertTrue(m_enc["is_encoded_read_module"])
    self.assertEqual(m_enc["encoded_read_fns"], 1)
    self.assertTrue(m_win["is_window_stage_module"])
    self.assertEqual(m_win["window_stage_fns"], 1)
    self.assertTrue(m_sort["is_sort_stage_module"])
    self.assertEqual(m_sort["sort_stage_fns"], 1)

    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      d = root / "dump"
      d.mkdir()
      (d / "tinylamb_ht_probe_first_hit-0.ll").write_text(
          ht_ir.split("define i64 @tinylamb_ht_probe_singleton")[0],
          encoding="utf-8",
      )
      (d / "tinylamb_ht_probe_singleton-5.ll").write_text(
          "define i64 @tinylamb_ht_probe_singleton"
          + ht_ir.split("define i64 @tinylamb_ht_probe_singleton", 1)[1].split(
              "define void @tinylamb_ht_build_flat16"
          )[0],
          encoding="utf-8",
      )
      (d / "tinylamb_ht_build_flat16-4.ll").write_text(
          "define void @tinylamb_ht_build_flat16"
          + ht_ir.split("define void @tinylamb_ht_build_flat16", 1)[1],
          encoding="utf-8",
      )
      (d / "tinylamb_encoded_stage-1.ll").write_text(enc_ir, encoding="utf-8")
      (d / "tinylamb_window_stage-2.ll").write_text(win_ir, encoding="utf-8")
      (d / "tinylamb_sort_stage-3.ll").write_text(sort_ir, encoding="utf-8")
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {"name": "tinylamb_ht_probe_first_hit-0", "tag": "tinylamb_ht_probe_first_hit", "tier": "B", "compiled": 1, "executed": 3, "rows": 2048},
                  {"name": "tinylamb_ht_probe_singleton-5", "tag": "tinylamb_ht_probe_singleton", "tier": "B", "compiled": 1, "executed": 1, "rows": 1024},
                  {"name": "tinylamb_ht_build_flat16-4", "tag": "tinylamb_ht_build_flat16", "tier": "B", "compiled": 1, "executed": 1, "rows": 1024},
                  {"name": "tinylamb_encoded_stage-1", "tag": "tinylamb_encoded_stage", "tier": "B", "compiled": 1, "executed": 2, "rows": 2048},
                  {"name": "tinylamb_window_stage-2", "tag": "tinylamb_window_stage", "tier": "B", "compiled": 1, "executed": 1, "rows": 1024},
                  {"name": "tinylamb_sort_stage-3", "tag": "tinylamb_sort_stage", "tier": "A", "compiled": 1, "executed": 1, "rows": 1024},
              ],
          }),
          encoding="utf-8",
      )
      exp_ok = root / "explain_ok.txt"
      exp_ok.write_text(
          "Pipeline: Stage 0 (HashJoinBuild): FullScan -> HashJoinBuild dop=4\n"
          "  ht_probe_llvm_rows=4096\n",
          encoding="utf-8",
      )
      exp_fb = root / "explain_fb.txt"
      exp_fb.write_text(
          "  ht_probe_llvm_rows=4096\n"
          "  ht_probe_cpp_fallback_rows=128\n",
          encoding="utf-8",
      )

      c_ok = jg.analyze_dump_dir("sql", d, explain_paths=[exp_ok])
      c_fb = jg.analyze_dump_dir("sql", d, explain_paths=[exp_fb])

    c_ok["obj_files_seen"] = 1
    c_ok["obj_files_parsed"] = 1
    c_ok["totals"]["vpcompress"] = 1
    c_fb["obj_files_seen"] = 1
    c_fb["obj_files_parsed"] = 1
    c_fb["totals"]["vpcompress"] = 1
    me_ok = {"total": 0, "unjustified": 0}

    f_pass, _ = jg.evaluate_gate(
        "G5",
        {"sql": c_ok},
        me_ok,
        require_ht_probe=True,
        require_narrow_lanes=True,
        require_encoded_reads=True,
        require_window_stage=True,
        require_sort_stage=True,
        require_zero_probe_fallback=True,
    )
    f_fb, _ = jg.evaluate_gate(
        "G5",
        {"sql": c_fb},
        me_ok,
        require_zero_probe_fallback=True,
    )
    f_missing, _ = jg.evaluate_gate(
        "G5",
        {"sql": _make_corpus()},
        me_ok,
        require_encoded_reads=True,
        require_window_stage=True,
        require_sort_stage=True,
        require_zero_probe_fallback=True,
    )
    summary = jg.format_summary({
        "gate": "G5",
        "ok": not f_pass,
        "corpora": {"sql": c_ok},
        "notes": [],
        "failures": f_pass,
    })

    self.assertEqual(f_pass, [])
    self.assertTrue(any("ht_probe_cpp_fallback_rows=128" in e for e in f_fb))
    self.assertTrue(any("--require-encoded-reads" in e for e in f_missing))
    self.assertTrue(any("--require-window-stage" in e for e in f_missing))
    self.assertTrue(any("--require-sort-stage" in e for e in f_missing))
    self.assertTrue(any("--require-zero-probe-fallback" in e for e in f_missing))
    self.assertIn("enc_mods=1 win_mods=1 sort_mods=1", summary)
    self.assertIn("probe_explain=llvm:4096/cpp_fb:0", summary)

  def test_stage4_lazy_ht_probe_latency_single_fn_and_explain_metrics(self):
    single_fn_ir = """
define i64 @tinylamb_ht_probe_pairs$tl0(ptr readonly %0) {
entry:
  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)
  ret i64 0
}
"""
    mono_fn_ir = single_fn_ir + """
define void @tinylamb_ht_probe_heads$tl0(ptr readonly %0) {
entry:
  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)
  ret void
}
"""
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      d_lazy = root / "lazy"
      d_slow = root / "slow"
      d_mono = root / "mono"
      for d in (d_lazy, d_slow, d_mono):
        d.mkdir()

      (d_lazy / "tinylamb_ht_probe_pairs-0.ll").write_text(
          single_fn_ir, encoding="utf-8"
      )
      (d_lazy / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [{
                  "name": "tinylamb_ht_probe_pairs-0",
                  "tag": "tinylamb_ht_probe_pairs",
                  "tier": "A",
                  "compiled": 1,
                  "executed": 3,
                  "rows": 3072,
                  "compile_us": {"total": 6800},
              }],
          }),
          encoding="utf-8",
      )

      (d_slow / "tinylamb_ht_probe_pairs-0.ll").write_text(
          single_fn_ir, encoding="utf-8"
      )
      (d_slow / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [{
                  "name": "tinylamb_ht_probe_pairs-0",
                  "tag": "tinylamb_ht_probe_pairs",
                  "tier": "A",
                  "compiled": 1,
                  "executed": 1,
                  "rows": 1024,
                  "compile_us": {"total": 138800},
              }],
          }),
          encoding="utf-8",
      )

      (d_mono / "tinylamb_ht_probe_stage-0.ll").write_text(
          mono_fn_ir, encoding="utf-8"
      )
      (d_mono / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [{
                  "name": "tinylamb_ht_probe_stage-0",
                  "tag": "tinylamb_ht_probe_stage",
                  "tier": "B",
                  "compiled": 1,
                  "executed": 1,
                  "rows": 1024,
                  "compile_us": {"total": 12000},
              }],
          }),
          encoding="utf-8",
      )

      exp_s4 = root / "explain_s4.txt"
      exp_s4.write_text(
          "Pipeline: Stage 0 (Fanout): FullScan -> Fanout dop=4 "
          "fanout_groups=2 fanout_branches=5 morsel_refills=11/37 "
          "partition_chains=1/8\n"
          "  ht_probe_llvm_rows=3072\n",
          encoding="utf-8",
      )

      c_lazy = jg.analyze_dump_dir("sql", d_lazy, explain_paths=[exp_s4])
      c_slow = jg.analyze_dump_dir("sql", d_slow)
      c_mono = jg.analyze_dump_dir("sql", d_mono)

    for c in (c_lazy, c_slow, c_mono):
      c["obj_files_seen"] = 1
      c["obj_files_parsed"] = 1
      c["totals"]["vpcompress"] = 1
    me_ok = {"total": 0, "unjustified": 0}

    f_lazy, _ = jg.evaluate_gate(
        "G5", {"sql": c_lazy}, me_ok, require_ht_probe=True,
        require_lazy_ht_probe=True, max_ht_probe_compile_ms=50.0,
    )
    f_slow, _ = jg.evaluate_gate(
        "G5", {"sql": c_slow}, me_ok, require_lazy_ht_probe=True,
        max_ht_probe_compile_ms=50.0,
    )
    f_mono, _ = jg.evaluate_gate(
        "G5", {"sql": c_mono}, me_ok, require_lazy_ht_probe=True,
        max_ht_probe_compile_ms=50.0,
    )
    summary = jg.format_summary({
        "gate": "G5",
        "ok": not f_lazy,
        "corpora": {"sql": c_lazy},
        "notes": [],
        "failures": f_lazy,
    })

    self.assertEqual(f_lazy, [])
    self.assertEqual(c_lazy["totals"]["ht_probe_max_fns_per_module"], 1)
    self.assertAlmostEqual(
        c_lazy["jit_stats"]["ht_probe_compile_ms"]["stages_ms"]["total"]["p50"],
        6.8,
    )
    self.assertEqual(c_lazy["explain_materialization"]["fanout_groups"], 2)
    self.assertEqual(c_lazy["explain_materialization"]["fanout_branches"], 5)
    self.assertEqual(c_lazy["explain_materialization"]["morsel_refill_flushes"], 11)
    self.assertEqual(
        c_lazy["explain_materialization"]["morsel_refill_tiles_coalesced"], 37
    )
    self.assertEqual(
        c_lazy["explain_materialization"]["partition_chains_wired"], 1
    )
    self.assertEqual(
        c_lazy["explain_materialization"]["partition_chain_partitions"], 8
    )
    self.assertTrue(any("138.80ms > 50.00ms" in e for e in f_slow))
    self.assertTrue(any("ht_probe_max_fns_per_module=2 > 1" in e for e in f_mono))
    self.assertIn("ht_probe_compile_ms (n=1, p50=6.80ms", summary)
    self.assertIn("stage4=fanout:2/5,refill:11/37,pchain:1/8", summary)

  def test_p32_max_fns_compile_budget_dead_loop_ptrtoint_alias_and_explain_crosscheck(self):
    # 1. Dead empty COUNT(*) loop detection (1-block self-loop & 2-block loop).
    dead_count_ir = """
define i64 @tinylamb_reduce_stage(ptr readonly %0, i64 %1, i64 %2) {
entry:
  br label %r.cnt.b
r.cnt.b:
  %i = phi i64 [ %1, %entry ], [ %nxt, %r.cnt.b ]
  %nxt = add nuw i64 %i, 1
  %cmp = icmp ult i64 %nxt, %2
  br i1 %cmp, label %r.cnt.b, label %done
done:
  ret i64 %2
}
"""
    clean_count_ir = """
define i64 @tinylamb_reduce_stage(ptr readonly %0, i64 %1, i64 %2) {
entry:
  %d = sub i64 %2, %1
  ret i64 %d
}
"""
    m_dead = jg.parse_ir_module("tinylamb_reduce_stage", dead_count_ir)
    m_clean = jg.parse_ir_module("tinylamb_reduce_stage", clean_count_ir)
    self.assertEqual(m_dead["dead_empty_loops"], 1)
    self.assertEqual(m_clean["dead_empty_loops"], 0)

    # 2. Entry align-64 ptrtoint allowed; in-loop / non-align ptrtoint caught;
    # NUMERIC ptrtoint separated behind --forbid-numeric-ptrtoint.
    align_pti_ir = """
define i64 @tinylamb_scalar_stage(ptr readonly %0, ptr %1, i64 %2) {
entry:
  %p0 = ptrtoint ptr %0 to i64
  %p1 = ptrtoint ptr %1 to i64
  %or = or i64 %p0, %p1
  %m = and i64 %or, 63
  %ok = icmp eq i64 %m, 0
  br i1 %ok, label %v, label %u
v:
  %x = load <8 x i64>, ptr %0, align 64, !alias.scope !0
  store <8 x i64> %x, ptr %1, align 64
  ret i64 %2
u:
  ret i64 0
}
"""
    bad_pti_ir = """
define i64 @tinylamb_scalar_stage(ptr readonly %0, ptr %1, i64 %2) {
entry:
  br label %loop
loop:
  %i = phi i64 [ 0, %entry ], [ %n, %loop ]
  %pi = ptrtoint ptr %0 to i64
  store i64 %pi, ptr %1, align 8
  %n = add i64 %i, 1
  %c = icmp ult i64 %n, %2
  br i1 %c, label %loop, label %done
done:
  ret i64 %2
}
"""
    num_pti_ir = """
define i64 @tinylamb_scalar_stage(ptr readonly %0, ptr %1, i64 %2) {
entry:
  %p = call ptr @TinylambStoreNumericParts(ptr %0, i64 0, i64 0, i64 2)
  %pi = ptrtoint ptr %p to i64
  store i64 %pi, ptr %1, align 8
  ret i64 %2
}
"""
    self.assertEqual(
        jg.parse_ir_module("tinylamb_scalar_stage", align_pti_ir)[
            "scalar_stage_non_align_ptrtoint"
        ],
        0,
    )
    self.assertEqual(
        jg.parse_ir_module("tinylamb_scalar_stage", bad_pti_ir)[
            "scalar_stage_non_align_ptrtoint"
        ],
        1,
    )
    m_num = jg.parse_ir_module("tinylamb_scalar_stage", num_pti_ir)
    self.assertEqual(m_num["scalar_stage_non_align_ptrtoint"], 0)
    self.assertEqual(m_num["scalar_stage_numeric_ptrtoint"], 1)

    # 3. Full v3-style multi-module corpus: pass vs violations (max_fns/mod > 2,
    # compile_ms > 30ms, dead empty loop, fake lamb_fused_jit_batches, missing
    # jit_compile_ms, and opt-in !alias.scope / NUMERIC ptrtoint).
    mono_reduce_ir = """
define i64 @tinylamb_reduce_stage(ptr %0) {
entry:
  ret i64 0
}
define i64 @tinylamb_reduce_stage_warm(ptr %0) {
entry:
  ret i64 0
}
define i64 @tinylamb_reduce_stage_gen(ptr %0) {
entry:
  ret i64 0
}
"""
    ht_no_as_ir = """
define i64 @tinylamb_ht_probe_direct(ptr readonly %0) {
entry:
  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)
  ret i64 0
}
"""
    win_no_as_ir = """
define void @tinylamb_win_boundary_mask(ptr readonly %0) {
entry:
  %v = load <16 x i8>, ptr %0, align 1
  ret void
}
"""
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      d_ok = root / "v3_ok"
      d_bad = root / "v3_bad"
      d_fake = root / "v3_fake"
      for d in (d_ok, d_bad, d_fake):
        d.mkdir()

      # Clean v3-style corpus.
      (d_ok / "tinylamb_scalar_stage-0.ll").write_text(align_pti_ir, encoding="utf-8")
      (d_ok / "tinylamb_scalar_stage-1.ll").write_text(num_pti_ir, encoding="utf-8")
      (d_ok / "tinylamb_reduce_stage-2.ll").write_text(clean_count_ir, encoding="utf-8")
      (d_ok / "tinylamb_ht_probe_direct-3.ll").write_text(ht_no_as_ir, encoding="utf-8")
      (d_ok / "tinylamb_window_boundary-4.ll").write_text(win_no_as_ir, encoding="utf-8")
      (d_ok / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {"name": "tinylamb_scalar_stage-0", "tag": "tinylamb_scalar_stage", "tier": "A", "compiled": 1, "executed": 41, "rows": 36000, "compile_us": {"total": 14000}},
                  {"name": "tinylamb_scalar_stage-1", "tag": "tinylamb_scalar_stage", "tier": "A", "compiled": 1, "executed": 41, "rows": 36000, "compile_us": {"total": 10000}},
                  {"name": "tinylamb_reduce_stage-2", "tag": "tinylamb_reduce_stage", "tier": "A", "compiled": 1, "executed": 10, "rows": 5768, "compile_us": {"total": 2000}},
                  {"name": "tinylamb_ht_probe_direct-3", "tag": "tinylamb_ht_probe_direct", "tier": "A", "compiled": 1, "executed": 11, "rows": 9300, "compile_us": {"total": 6000}},
                  {"name": "tinylamb_window_boundary-4", "tag": "tinylamb_window_boundary", "tier": "A", "compiled": 1, "executed": 1, "rows": 3600, "compile_us": {"total": 13500}},
              ],
              "stage_opt": {"unchecked_guarded": 4, "pow2_hints": 2},
          }),
          encoding="utf-8",
      )
      exp_ok = root / "exp_ok.txt"
      exp_ok.write_text(
          "lamb_fused_jit_batches=41\n"
          "Pipeline: Stage 0 (Output): FullScan -> Projection -> Output "
          "dop=4 jit_compiles=5 jit_compile_ms=45.5\n",
          encoding="utf-8",
      )

      # Violation corpus: 3-fn reduce module, 52.9ms compile, dead loop, bad ptrtoint.
      (d_bad / "tinylamb_reduce_stage-0.ll").write_text(mono_reduce_ir, encoding="utf-8")
      (d_bad / "tinylamb_reduce_stage-1.ll").write_text(dead_count_ir, encoding="utf-8")
      (d_bad / "tinylamb_scalar_stage-2.ll").write_text(bad_pti_ir, encoding="utf-8")
      (d_bad / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {"name": "tinylamb_reduce_stage-0", "tag": "tinylamb_reduce_stage", "tier": "A", "compiled": 1, "executed": 2, "rows": 1024, "compile_us": {"total": 52900}},
                  {"name": "tinylamb_reduce_stage-1", "tag": "tinylamb_reduce_stage", "tier": "A", "compiled": 1, "executed": 1, "rows": 1024, "compile_us": {"total": 3000}},
                  {"name": "tinylamb_scalar_stage-2", "tag": "tinylamb_scalar_stage", "tier": "A", "compiled": 1, "executed": 1, "rows": 1024, "compile_us": {"total": 5000}},
              ],
              "stage_opt": {"unchecked_guarded": 1},
          }),
          encoding="utf-8",
      )

      # Silent Tier C0 fallback / fake batches + jit_compile_ms=0 corpus (E1 pre-P0-3).
      (d_fake / "tinylamb_reduce_stage-0.ll").write_text(clean_count_ir, encoding="utf-8")
      (d_fake / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {"name": "tinylamb_reduce_stage-0", "tag": "tinylamb_reduce_stage", "tier": "A", "compiled": 1, "executed": 5, "rows": 5000, "compile_us": {"total": 12000}},
              ],
          }),
          encoding="utf-8",
      )
      exp_fake = root / "exp_fake.txt"
      exp_fake.write_text(
          "lamb_fused_jit_batches=41\n"
          "Pipeline: Stage 0 (Output): FullScan -> Selection -> Projection -> Output "
          "dop=4 jit_compiles=0 jit_compile_ms=0.0\n",
          encoding="utf-8",
      )

      c_ok = jg.analyze_dump_dir("v3", d_ok, explain_paths=[exp_ok])
      c_bad = jg.analyze_dump_dir("v3", d_bad)
      c_fake = jg.analyze_dump_dir("v3", d_fake, explain_paths=[exp_fake])

    for c in (c_ok, c_bad, c_fake):
      c["obj_files_seen"] = 1
      c["obj_files_parsed"] = 1
      c["totals"]["vpcompress"] = 1
    me_ok = {"total": 0, "unjustified": 0}

    f_ok, _ = jg.evaluate_gate("G5", {"v3": c_ok}, me_ok)
    f_as, _ = jg.evaluate_gate(
        "G5", {"v3": c_ok}, me_ok, require_ht_window_alias_scope=True
    )
    f_num, _ = jg.evaluate_gate(
        "G5", {"v3": c_ok}, me_ok, forbid_numeric_ptrtoint=True
    )
    f_bad, _ = jg.evaluate_gate("G5", {"v3": c_bad}, me_ok)
    f_fake, _ = jg.evaluate_gate("G5", {"v3": c_fake}, me_ok)

    self.assertEqual(f_ok, [])
    self.assertTrue(any("missing !alias.scope" in e for e in f_as))
    self.assertTrue(any("scalar_stage_numeric_ptrtoint=1" in e for e in f_num))
    self.assertTrue(any("reduce max_fns/mod=3 > 1" in e for e in f_bad))
    self.assertTrue(any("reduce compile max=52.90ms > 30.00ms" in e for e in f_bad))
    self.assertTrue(any("dead_empty_loops=1" in e for e in f_bad))
    self.assertTrue(any("scalar_stage_non_align_ptrtoint=1" in e for e in f_bad))
    self.assertTrue(any("silent Tier C0 fallback" in e for e in f_fake))
    self.assertTrue(any("jit_compile_ms=0" in e for e in f_fake))


  def test_w6_enc_codec_single_fn_ceilings_and_filter_reduce_fusion(self):
    # 1. Lazy encoded codec kernels classify separately from per-expression
    #    encoded stages, with their own single-fn and compile ceilings.
    self.assertEqual(
        jg._classify_module_kind("tinylamb_enc_dict_probe"), "enc_codec")
    self.assertEqual(
        jg._classify_module_kind("tinylamb_enc_forbp_unpack_fl"), "enc_codec")
    self.assertEqual(
        jg._classify_module_kind("tinylamb_encoded_stage"), "encoded")
    self.assertIn("enc_codec", jg.SINGLE_FN_MODULE_KINDS)
    self.assertLessEqual(jg.DEFAULT_MAX_COMPILE_MS_BY_KIND["encoded"], 80.0)
    self.assertLessEqual(jg.DEFAULT_MAX_COMPILE_MS_BY_KIND["enc_codec"], 45.0)
    me_ok = {"total": 0, "unjustified": 0}
    c_multi = _make_corpus("sql")
    c_multi["max_fns_per_module_by_kind"] = {"enc_codec": 3, "encoded": 7}
    f_multi, _ = jg.evaluate_gate("G5", {"sql": c_multi}, me_ok)
    c_slow = _make_corpus("sql")
    c_slow["jit_stats"]["compile_ms_by_kind"] = {
        "encoded": {"count": 1,
                    "stages_ms": {"total": {"max": 147.0}}},
        "enc_codec": {"count": 1,
                      "stages_ms": {"total": {"max": 30.0}}},
    }
    f_slow, _ = jg.evaluate_gate("G5", {"sql": c_slow}, me_ok)

    # 2. P1-2(a) Filter -> Reduce fusion is parsed from EXPLAIN ANALYZE and
    #    enforced by --require-filter-reduce-fusion.
    fused_log = (
        '["Pipeline: Stage 0 (SharedCteMaterialize): FullScan: fact -> '
        'Projection -> Fanout(2) | Stage 1 (StreamAggregate): SharedCteScan '
        '-> Rename -> Projection -> Selection -> Projection -> StreamAggregate '
        'dop=9 fused_reduce_stages=2 interpreted_stages=4 '
        'fused_filter_reduce_batches=82 fanout_groups=1 fanout_branches=2"]\n'
    )
    unfused_log = fused_log.replace(" fused_filter_reduce_batches=82", "")
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      p_fused = root / "fused.txt"
      p_unfused = root / "unfused.txt"
      p_fused.write_text(fused_log, encoding="utf-8")
      p_unfused.write_text(unfused_log, encoding="utf-8")
      info_fused = jg.parse_explain_materialization_boundaries([p_fused])
      info_unfused = jg.parse_explain_materialization_boundaries([p_unfused])
    c_fused = _make_corpus("sql")
    c_fused["explain_materialization"] = info_fused
    c_unfused = _make_corpus("sql")
    c_unfused["explain_materialization"] = info_unfused
    f_fused, _ = jg.evaluate_gate(
        "G5", {"sql": c_fused}, me_ok, require_filter_reduce_fusion=True)
    f_unfused, _ = jg.evaluate_gate(
        "G5", {"sql": c_unfused}, me_ok, require_filter_reduce_fusion=True)
    f_no_log, _ = jg.evaluate_gate(
        "G5", {"sql": _make_corpus("sql")}, me_ok,
        require_filter_reduce_fusion=True)

    self.assertTrue(any("enc_codec max_fns/mod=3 > 1" in e for e in f_multi))
    self.assertFalse(any("encoded max_fns" in e for e in f_multi))
    self.assertTrue(
        any("encoded compile max=147.00ms > 80.00ms" in e for e in f_slow))
    self.assertFalse(any("enc_codec compile max" in e for e in f_slow))
    self.assertEqual(info_fused["fused_filter_reduce_batches"], 82)
    self.assertEqual(info_unfused["fused_filter_reduce_batches"], 0)
    self.assertFalse(any("filter-reduce-fusion" in e for e in f_fused))
    self.assertTrue(
        any("fused_filter_reduce_batches=0" in e for e in f_unfused))
    self.assertTrue(any("requires --explain-log" in e and
                        "filter-reduce-fusion" in e for e in f_no_log))

  def test_w7_stage_opt_rate_with_encoded_stage_honest_accounting(self):
    trivial_ss = (
        "define i64 @tinylamb_scalar_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  %v = add <8 x i64> zeroinitializer, zeroinitializer\n"
        "  ret i64 0\n"
        "}\n"
    )
    i128_decl_comment_ss = (
        "define i64 @tinylamb_scalar_stage(i128 %0, i128 %1) {\n"
        "mul:\n"
        "  ; %fake = mul i64 %0, %1\n"
        "  %m = call { i128, i1 } @llvm.smul.with.overflow.i128(i128 %0, i128 %1)\n"
        "  ret i64 0\n"
        "}\n"
        "declare { i64, i1 } @llvm.smul.with.overflow.i64(i64, i64)\n"
    )
    arith_ss = (
        "define i64 @tinylamb_scalar_stage(i64 %0, i64 %1) {\n"
        "entry:\n"
        "  %v = mul i64 %0, %1\n"
        "  ret i64 %v\n"
        "}\n"
    )
    enc_ir = (
        "define i64 @tinylamb_encoded_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
    )

    def _run_case(ss_ir: str, with_enc: bool, so: dict[str, int],
                  *, include_ss: bool = True):
      with tempfile.TemporaryDirectory() as td:
        d = Path(td)
        kernels = []
        if include_ss:
          (d / "tinylamb_scalar_stage-0.ll").write_text(
              ss_ir, encoding="utf-8")
          kernels.append({
              "name": "tinylamb_scalar_stage-0",
              "tag": "tinylamb_scalar_stage",
              "tier": "A",
              "compiled": 1,
              "executed": 1,
          })
        if with_enc:
          (d / "tinylamb_encoded_stage-1.ll").write_text(
              enc_ir, encoding="utf-8")
          kernels.append({
              "name": "tinylamb_encoded_stage-1",
              "tag": "tinylamb_encoded_stage",
              "tier": "B",
              "compiled": 1,
              "executed": 1,
          })
        (d / "jit_stats-1.json").write_text(
            json.dumps({"schema": 1, "kernels": kernels, "stage_opt": so}),
            encoding="utf-8",
        )
        c = jg.analyze_dump_dir("sql", d)
      c["obj_files_seen"] = 1
      c["obj_files_parsed"] = 1
      c["totals"]["vpcompress"] = 1
      return c

    me_ok = {"total": 0, "unjustified": 0}
    zero_fire_nonzero_facts = {
        "unchecked_proven": 0,
        "unchecked_guarded": 0,
        "in_range_detected": 0,
        "pow2_hints": 0,
        "true_only_marked": 2,
    }
    all_zero = {
        "unchecked_proven": 0,
        "unchecked_guarded": 0,
        "in_range_detected": 0,
        "pow2_hints": 0,
    }
    dec64_simd_ss = (
        "define i64 @tinylamb_scalar_stage(<8 x i64> %a, <8 x i64> %b) {\n"
        "dec.mulsc.ok:\n"
        "  %p = mul <8 x i64> %a, %b\n"
        "  br label %dec.mulhi.ok\n"
        "dec.mulhi.ok:\n"
        "  %q = mul <8 x i64> %a, %b\n"
        "  br label %dec.mulhi.ok1\n"
        "dec.mulhi.ok1:\n"
        "  %r = mul <8 x i64> %a, %b\n"
        "  ret i64 0\n"
        "}\n"
    )
    dec64_plus_int_ovf_ss = (
        "define i64 @tinylamb_scalar_stage(i64 %a, i64 %b) {\n"
        "dec.lit.ok:\n"
        "  %p = call {i64, i1} @llvm.smul.with.overflow.i64(i64 %a, i64 %b)\n"
        "  ret i64 0\n"
        "}\n"
    )
    dec64_plus_int_mul_ss = (
        "define i64 @tinylamb_scalar_stage(<8 x i64> %va, <8 x i64> %vb, "
        "i64 %a, i64 %b) {\n"
        "dec.mulsc.ok:\n"
        "  %vp = mul <8 x i64> %va, %vb\n"
        "  br label %int.body\n"
        "int.body:\n"
        "  %p = mul i64 %a, %b\n"
        "  ret i64 %p\n"
        "}\n"
    )
    c_enc_trivial = _run_case(trivial_ss, True, zero_fire_nonzero_facts)
    c_enc_i128 = _run_case(i128_decl_comment_ss, True, zero_fire_nonzero_facts)
    c_enc_dec64 = _run_case(dec64_simd_ss, True, zero_fire_nonzero_facts)
    c_enc_dec64_ovf = _run_case(
        dec64_plus_int_ovf_ss, True, zero_fire_nonzero_facts)
    c_enc_dec64_mul = _run_case(
        dec64_plus_int_mul_ss, True, zero_fire_nonzero_facts)
    c_enc_all_zero = _run_case(trivial_ss, True, all_zero)
    c_enc_arith = _run_case(arith_ss, True, zero_fire_nonzero_facts)
    c_no_enc = _run_case(trivial_ss, False, zero_fire_nonzero_facts)
    c_only_enc = _run_case(
        trivial_ss, True, {"pow2_hints": 2}, include_ss=False)

    f_trivial, n_trivial = jg.evaluate_gate("G5", {"sql": c_enc_trivial}, me_ok)
    f_i128, n_i128 = jg.evaluate_gate("G5", {"sql": c_enc_i128}, me_ok)
    f_dec64, n_dec64 = jg.evaluate_gate("G5", {"sql": c_enc_dec64}, me_ok)
    f_dec64_ovf, _ = jg.evaluate_gate("G5", {"sql": c_enc_dec64_ovf}, me_ok)
    f_dec64_mul, _ = jg.evaluate_gate("G5", {"sql": c_enc_dec64_mul}, me_ok)
    f_all_zero, _ = jg.evaluate_gate("G5", {"sql": c_enc_all_zero}, me_ok)
    f_arith, _ = jg.evaluate_gate("G5", {"sql": c_enc_arith}, me_ok)
    f_no_enc, _ = jg.evaluate_gate("G5", {"sql": c_no_enc}, me_ok)
    summary = jg.format_summary({
        "gate": "G5",
        "ok": not f_trivial,
        "corpora": {"sql": c_enc_trivial},
        "notes": n_trivial,
        "failures": f_trivial,
    })

    self.assertEqual(c_enc_trivial["stage_opt_fire_rate"], 0.0)
    self.assertEqual(c_enc_trivial["encoded_stage_files"], 1)
    self.assertEqual(c_enc_trivial["scalar_stage_opt_candidate_mods"], 0)
    self.assertEqual(c_enc_i128["scalar_stage_opt_candidate_mods"], 0)
    self.assertEqual(c_enc_dec64["scalar_stage_opt_candidate_mods"], 0)
    self.assertEqual(c_enc_dec64_ovf["scalar_stage_opt_candidate_mods"], 1)
    self.assertEqual(c_enc_dec64_mul["scalar_stage_opt_candidate_mods"], 1)
    self.assertFalse(any("stage_opt_fire_rate" in e for e in f_trivial))
    self.assertFalse(any("stage_opt_fire_rate" in e for e in f_i128))
    self.assertFalse(any("stage_opt_fire_rate" in e for e in f_dec64))
    self.assertTrue(any("stage_opt_fire_rate=0.0" in e for e in f_dec64_ovf))
    self.assertTrue(any("stage_opt_fire_rate=0.0" in e for e in f_dec64_mul))
    self.assertTrue(
        any("no integer overflow/div stage_opt fire candidates" in n
            for n in n_i128))
    self.assertTrue(
        any("no integer overflow/div stage_opt fire candidates" in n
            for n in n_dec64))
    self.assertTrue(
        any("no integer overflow/div stage_opt fire candidates" in n
            for n in n_trivial))
    self.assertIn("stage_opt_rate=0.00(enc=1)", summary)
    self.assertTrue(any("stage_opt_fire_rate=0.0" in e for e in f_all_zero))
    self.assertTrue(any("stage_opt_fire_rate=0.0" in e for e in f_arith))
    self.assertTrue(any("stage_opt_fire_rate=0.0" in e for e in f_no_enc))
    self.assertEqual(c_only_enc["stage_opt_fire_rate"], 2.0)

  def test_w7_numeric_ptrtoint_ignores_datalayout_and_alias_scope_reporting(self):
    non_num_ir = (
        'target datalayout = "e-m:e-i64:64-i128:128-S128"\n'
        "define i64 @tinylamb_scalar_stage(ptr %0, ptr %1) {\n"
        "entry:\n"
        "  %pi = ptrtoint ptr %0 to i64\n"
        "  store i64 %pi, ptr %1, align 8\n"
        "  ret i64 0\n"
        "}\n"
    )
    num_regs_ir = (
        'target datalayout = "e-m:e-i64:64-i128:128-S128"\n'
        "define i64 @tinylamb_scalar_stage(ptr %0, ptr %1) {\n"
        "entry:\n"
        "  %r = call { ptr, i64 } @TinylambNumericOpRegsArith("
        "i64 0, i64 0, i64 0, i64 0, i64 1, ptr %0)\n"
        "  %p = extractvalue { ptr, i64 } %r, 0\n"
        "  %pi = ptrtoint ptr %p to i64\n"
        "  store i64 %pi, ptr %1, align 8\n"
        "  ret i64 0\n"
        "}\n"
    )
    ht_ok = (
        "define i64 @tinylamb_ht_probe_direct(ptr %0) {\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  %x = load i64, ptr %0, !alias.scope !0\n"
        "  ret i64 %x\n"
        "}\n"
    )
    win_miss = (
        "define void @tinylamb_win_boundary_mask(ptr %0) {\n"
        "  ret void\n"
        "}\n"
    )

    m_non_num = jg.parse_ir_module("tinylamb_scalar_stage", non_num_ir)
    m_num = jg.parse_ir_module("tinylamb_scalar_stage", num_regs_ir)
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_scalar_stage-0.ll").write_text(non_num_ir, encoding="utf-8")
      (d / "tinylamb_scalar_stage-1.ll").write_text(num_regs_ir, encoding="utf-8")
      (d / "tinylamb_ht_probe_direct-2.ll").write_text(ht_ok, encoding="utf-8")
      (d / "tinylamb_window_boundary-3.ll").write_text(win_miss, encoding="utf-8")
      c = jg.analyze_dump_dir("sql", d)
    c["obj_files_seen"] = 1
    c["obj_files_parsed"] = 1
    c["totals"]["vpcompress"] = 1
    me_ok = {"total": 0, "unjustified": 0}
    f_default, _ = jg.evaluate_gate("G5", {"sql": c}, me_ok, allow_missing_stats=True)
    f_strict, _ = jg.evaluate_gate(
        "G5",
        {"sql": c},
        me_ok,
        allow_missing_stats=True,
        require_ht_window_alias_scope=True,
        forbid_numeric_ptrtoint=True,
    )
    summary = jg.format_summary({
        "gate": "G5",
        "ok": not f_strict,
        "corpora": {"sql": c},
        "notes": [],
        "failures": f_strict,
    })

    self.assertFalse(m_non_num["is_numeric_module"])
    self.assertEqual(m_non_num["scalar_stage_non_align_ptrtoint"], 1)
    self.assertEqual(m_non_num["scalar_stage_numeric_ptrtoint"], 0)
    self.assertTrue(m_num["is_numeric_module"])
    self.assertEqual(m_num["scalar_stage_non_align_ptrtoint"], 0)
    self.assertEqual(m_num["scalar_stage_numeric_ptrtoint"], 1)
    self.assertTrue(
        any("scalar_stage_non_align_ptrtoint=1" in e
            and "fns=[tinylamb_scalar_stage-0:tinylamb_scalar_stage]" in e
            for e in f_default))
    self.assertFalse(any("numeric_ptrtoint" in e for e in f_default))
    self.assertTrue(
        any("ht_probe=0 window=1" in e for e in f_strict))
    self.assertTrue(
        any("scalar_stage_numeric_ptrtoint=1" in e for e in f_strict))
    self.assertIn("alias_scope[ht=1/1,win=0/1]", summary)
    self.assertIn("pti=1(num=1)", summary)

    # jit_test is ratcheted to 0 non-alignment ptrtoint sites (L-P0-2).
    c_jt_ok = _make_corpus("jit_test", scalar_stage_non_align_ptrtoint=0)
    c_jt_over = _make_corpus("jit_test", scalar_stage_non_align_ptrtoint=1)
    c_jt_over["scalar_stage_non_align_ptrtoint_fns"] = ["tinylamb_scalar_stage-9:g"]
    f_jt_ok, _ = jg.evaluate_gate("G5", {"jit_test": c_jt_ok}, me_ok)
    f_jt_over, _ = jg.evaluate_gate("G5", {"jit_test": c_jt_over}, me_ok)
    self.assertFalse(any("scalar_stage_non_align_ptrtoint" in e for e in f_jt_ok))
    self.assertTrue(any(
        "scalar_stage_non_align_ptrtoint=1" in e
        and "fns=[tinylamb_scalar_stage-9:g]" in e
        for e in f_jt_over
    ))

  def test_w7_dead_empty_loops_reports_offending_function_names(self):
    dead_ir = (
        "define i64 @tinylamb_scalar_stage_gen(i64 %0, i64 %1) {\n"
        "entry:\n"
        "  br label %l\n"
        "l:\n"
        "  %i = phi i64 [ %0, %entry ], [ %n, %l ]\n"
        "  %n = add i64 %i, 1\n"
        "  %c = icmp ult i64 %n, %1\n"
        "  br i1 %c, label %l, label %done\n"
        "done:\n"
        "  ret i64 %1\n"
        "}\n"
    )
    m = jg.parse_ir_module("tinylamb_scalar_stage", dead_ir)
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_scalar_stage-7.ll").write_text(dead_ir, encoding="utf-8")
      c_jt = jg.analyze_dump_dir("jit_test", d)
      c_sql = jg.analyze_dump_dir("sql", d)
    for c in (c_jt, c_sql):
      c["obj_files_seen"] = 1
      c["obj_files_parsed"] = 1
      c["totals"]["vpcompress"] = 1
    me_ok = {"total": 0, "unjustified": 0}
    f_jt, _ = jg.evaluate_gate(
        "G5", {"jit_test": c_jt}, me_ok, allow_missing_stats=True)
    f_sql, _ = jg.evaluate_gate(
        "G5", {"sql": c_sql}, me_ok, allow_missing_stats=True)

    self.assertEqual(m["dead_empty_loop_fns"], ["tinylamb_scalar_stage_gen"])
    self.assertEqual(
        c_sql["dead_empty_loop_fns"],
        ["tinylamb_scalar_stage-7:tinylamb_scalar_stage_gen"],
    )
    self.assertTrue(any(
        "dead_empty_loops=1" in e
        and "fns=[tinylamb_scalar_stage-7:tinylamb_scalar_stage_gen]" in e
        for e in f_jt
    ))
    self.assertTrue(any(
        "dead_empty_loops=1" in e
        and "fns=[tinylamb_scalar_stage-7:tinylamb_scalar_stage_gen]" in e
        for e in f_sql
    ))

  def test_w7_vpcompress_exempt_only_when_filter_reduce_fuses_selection_away(self):
    me_ok = {"total": 0, "unjustified": 0}

    def _corp(explain_text: str | None, *, compressstore_post: int = 0):
      c = _make_corpus("sql", vpcompress=0, compressstore_post=compressstore_post)
      if explain_text is not None:
        with tempfile.TemporaryDirectory() as td:
          ep = Path(td) / "explain.txt"
          ep.write_text(explain_text, encoding="utf-8")
          c["explain_materialization"] = jg.parse_explain_materialization_boundaries([ep])
      return c

    fused_clean = (
        "Pipeline: Stage 0 (StreamAggregate): FullScan -> StreamAggregate "
        "dop=8 fused_filter_reduce_batches=82 selection_compactions=0 "
        "lamb_select_jit_batches=0 lamb_encoded_jit_batches=0\n"
    )
    fused_cross_query = (
        "Pipeline: Stage 0 (StreamAggregate): FullScan -> StreamAggregate "
        "dop=8 fused_filter_reduce_batches=82 selection_compactions=0 "
        "lamb_select_jit_batches=80 lamb_encoded_jit_batches=0\n"
        "Pipeline: Stage 0 (Output): FullScan -> Projection -> Output "
        "dop=8 lamb_select_jit_batches=0 lamb_encoded_jit_batches=120\n"
    )
    fused_with_compact = (
        "Pipeline: Stage 0 (StreamAggregate): FullScan -> StreamAggregate "
        "dop=8 fused_filter_reduce_batches=82 selection_compactions=2 "
        "lamb_select_jit_batches=0 lamb_encoded_jit_batches=0\n"
    )
    fused_with_scalar_sel = (
        "Pipeline: Stage 0 (StreamAggregate): FullScan -> StreamAggregate "
        "dop=8 fused_filter_reduce_batches=82 selection_compactions=0 "
        "lamb_select_jit_batches=5 lamb_encoded_jit_batches=0\n"
    )
    unfused = (
        "Pipeline: Stage 0 (Output): FullScan -> Selection -> Output "
        "dop=8 fused_filter_reduce_batches=0 selection_compactions=0\n"
    )

    f_clean, n_clean = jg.evaluate_gate("G5", {"sql": _corp(fused_clean)}, me_ok)
    f_cross, _ = jg.evaluate_gate("G5", {"sql": _corp(fused_cross_query)}, me_ok)
    f_compact, _ = jg.evaluate_gate("G5", {"sql": _corp(fused_with_compact)}, me_ok)
    f_scalar_sel, _ = jg.evaluate_gate("G5", {"sql": _corp(fused_with_scalar_sel)}, me_ok)
    f_cs_ir, _ = jg.evaluate_gate(
        "G5", {"sql": _corp(fused_clean, compressstore_post=1)}, me_ok)
    f_unfused, _ = jg.evaluate_gate("G5", {"sql": _corp(unfused)}, me_ok)
    f_req, _ = jg.evaluate_gate(
        "G5", {"sql": _corp(fused_clean)}, me_ok, require_vpcompress=True)

    self.assertFalse(any("vpcompress" in e for e in f_clean))
    self.assertTrue(any("skipped vpcompress>0" in n for n in n_clean))
    self.assertTrue(any("vpcompress instructions=0" in e for e in f_cross))
    self.assertTrue(any("vpcompress instructions=0" in e for e in f_compact))
    self.assertTrue(any("vpcompress instructions=0" in e for e in f_scalar_sel))
    self.assertTrue(any("vpcompress instructions=0" in e for e in f_cs_ir))
    self.assertTrue(any("vpcompress instructions=0" in e for e in f_unfused))
    self.assertTrue(any("vpcompress instructions=0" in e for e in f_req))

  def test_w8_wave7_ht_probe_composite_star_direct_and_window_kernels(self):
    me_ok = {"total": 0, "unjustified": 0}
    ht_pf_ir = (
        "define i64 @tinylamb_ht_probe_u128(ptr %0) {\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  ret i64 0\n"
        "}\n"
        "define i64 @tinylamb_ht_probe_multi_i64(ptr %0) {\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  ret i64 0\n"
        "}\n"
        "define i64 @tinylamb_ht_probe_composite(ptr %0) {\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  ret i64 0\n"
        "}\n"
        "define i64 @tinylamb_ht_probe_star_step_direct(ptr %0) {\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  ret i64 0\n"
        "}\n"
    )
    ht_star_direct_no_pf = (
        "define i64 @tinylamb_ht_probe_star_step_direct(ptr %0) {\n"
        "  ret i64 0\n"
        "}\n"
    )
    win_names = (
        "tinylamb_win_double_rows_u",
        "tinylamb_win_double_range_u",
        "tinylamb_win_double_whole",
        "tinylamb_win_double_bounded",
        "tinylamb_win_daba_rows_u",
        "tinylamb_win_daba_range_u",
        "tinylamb_win_daba_whole",
        "tinylamb_win_daba_bounded",
        "tinylamb_win_rows_count",
        "tinylamb_win_rows_count_null",
        "tinylamb_win_rows_sum",
        "tinylamb_win_rows_sum_null",
        "tinylamb_win_rows_avg",
        "tinylamb_win_rows_avg_null",
    )
    win_ir = "".join(
        f"define i64 @{name}(ptr %0) {{\n  ret i64 0\n}}\n"
        for name in win_names
    )

    m_ht_ok = jg.parse_ir_module("tinylamb_ht_probe_u128", ht_pf_ir)
    m_ht_no_pf = jg.parse_ir_module(
        "tinylamb_ht_probe_star_step_direct", ht_star_direct_no_pf)
    m_win = jg.parse_ir_module("tinylamb_window_double_bounded", win_ir)

    self.assertEqual(m_ht_ok["ht_probe_fns"], 4)
    self.assertEqual(m_ht_ok["ht_probe_stage_fns"], 4)
    self.assertEqual(m_ht_ok["ht_probe_prefetch_req_fns"], 4)
    self.assertEqual(m_ht_ok["ht_probe_prefetch_fns"], 4)
    self.assertEqual(m_ht_no_pf["ht_probe_prefetch_req_fns"], 1)
    self.assertEqual(m_ht_no_pf["ht_probe_prefetch_fns"], 0)
    self.assertTrue(m_win["is_window_stage_module"])
    self.assertEqual(m_win["window_stage_fns"], len(win_names))

    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_ht_probe_u128-0.ll").write_text(
          "define i64 @tinylamb_ht_probe_u128(ptr %0) {\n"
          "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
          "  ret i64 0\n"
          "}\n",
          encoding="utf-8",
      )
      (d / "tinylamb_ht_probe_star_step_direct-1.ll").write_text(
          ht_star_direct_no_pf, encoding="utf-8")
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {
                      "name": "tinylamb_ht_probe_u128-0",
                      "tag": "tinylamb_ht_probe_u128",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 2,
                      "rows": 2048,
                      "compile_us": {"total": 4000},
                  },
                  {
                      "name": "tinylamb_ht_probe_multi_i64-2",
                      "tag": "tinylamb_ht_probe_multi_i64",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 1024,
                      "compile_us": {"total": 5000},
                  },
                  {
                      "name": "tinylamb_ht_probe_composite-3",
                      "tag": "tinylamb_ht_probe_composite",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 512,
                      "compile_us": {"total": 6000},
                  },
              ],
          }),
          encoding="utf-8",
      )
      c = jg.analyze_dump_dir("sql", d)

    f_g5, _ = jg.evaluate_gate(
        "G5", {"sql": c}, me_ok, allow_missing_stats=False)
    self.assertEqual(c["jit_stats"]["ht_probe_compile_ms"]["count"], 3)
    self.assertEqual(c["totals"]["ht_probe_prefetch_req_fns"], 2)
    self.assertEqual(c["totals"]["ht_probe_prefetch_fns"], 1)
    self.assertTrue(
        any("ht_probe fns without llvm.prefetch=1" in e for e in f_g5))

  def test_w8_group_agg_inv_reload_opt_in_flag(self):
    me_ok = {"total": 0, "unjustified": 0}
    ga_bad_ir = """
define i64 @tinylamb_group_agg(ptr nonnull readonly align 8 captures(none) dereferenceable(392) %0, i64 %1) {
entry:
  br label %ga.loop.b
common.ret:
  ret i64 0
ga.loop.b:
  %i = phi i64 [ 0, %entry ], [ %nxt, %ga.loop.b ]
  %p = getelementptr inbounds nuw i8, ptr %0, i64 328
  %w = load i32, ptr %p, align 4
  %nxt = add nuw i64 %i, 1
  %c = icmp ult i64 %nxt, %1
  br i1 %c, label %ga.loop.b, label %common.ret
}
"""
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_group_agg-0.ll").write_text(ga_bad_ir, encoding="utf-8")
      c = jg.analyze_dump_dir("sql", d)
    c["obj_files_seen"] = 1
    c["obj_files_parsed"] = 1
    c["totals"]["vpcompress"] = 1

    f_default_g5, _ = jg.evaluate_gate(
        "G5", {"sql": c}, me_ok, allow_missing_stats=True)
    f_req_g5, _ = jg.evaluate_gate(
        "G5",
        {"sql": c},
        me_ok,
        allow_missing_stats=True,
        require_group_agg_no_inv_reload=True,
    )
    f_default_g1, _ = jg.evaluate_gate(
        "G1", {"sql": c}, me_ok, allow_missing_stats=True)
    f_req_g1, _ = jg.evaluate_gate(
        "G1",
        {"sql": c},
        me_ok,
        allow_missing_stats=True,
        require_group_agg_no_inv_reload=True,
    )
    f_g0, _ = jg.evaluate_gate(
        "G0",
        {"sql": c},
        me_ok,
        allow_missing_stats=True,
        require_group_agg_no_inv_reload=True,
    )

    self.assertEqual(c["totals"]["hot_loop_invariant_reloads_stage"], 0)
    self.assertEqual(c["totals"]["hot_loop_invariant_reloads_group_agg"], 1)
    self.assertEqual(c["totals"]["hot_loop_invariant_reloads"], 1)
    self.assertTrue(any("hot_loop_invariant_reloads_group_agg=1" in e for e in f_default_g5))
    self.assertTrue(any("hot_loop_invariant_reloads_group_agg=1" in e for e in f_req_g5))
    self.assertFalse(any("hot_loop_invariant_reloads_group_agg" in e for e in f_default_g1))
    self.assertTrue(any("hot_loop_invariant_reloads_group_agg=1" in e for e in f_req_g1))
    self.assertFalse(any("hot_loop_invariant_reloads_group_agg" in e for e in f_g0))

  def test_w9_solo_warm_counted_as_hot_and_per_kind_max_fns_caps(self):
    def _insns(n_rsp: int, n_plain: int) -> str:
      lines: list[str] = []
      off = 0
      for i in range(n_rsp):
        lines.append(
            f"  {off:x}: 48 8b 44 24 {i * 8:02x}\tmovq\t0x{i * 8:x}(%rsp), %rax"
        )
        off += 5
      for _ in range(n_plain):
        lines.append(f"  {off:x}: 48 01 c8\taddq\t%rcx, %rax")
        off += 3
      return "\n".join(lines)

    solo_warm_disasm = (
        "Disassembly of section .text:\n"
        "0000000000000000 <tinylamb_scalar_stage_warm$tl0>:\n"
        + _insns(3, 22)
        + "\n"
    )
    coexist_disasm = (
        "Disassembly of section .text:\n"
        "0000000000000000 <tinylamb_scalar_stage$tl0>:\n"
        + _insns(0, 20)
        + "\n"
        "0000000000000100 <tinylamb_scalar_stage_warm$tl0>:\n"
        + _insns(10, 10)
        + "\n"
    )
    warm_plus_cold_disasm = (
        "Disassembly of section .text:\n"
        "0000000000000000 <tinylamb_scalar_stage_warm$tl0>:\n"
        + _insns(3, 22)
        + "\n"
        "0000000000000100 <tinylamb_scalar_stage_cold$tl0>:\n"
        + _insns(10, 10)
        + "\n"
    )
    om_solo = jg.parse_objdump_text(solo_warm_disasm)
    om_coexist = jg.parse_objdump_text(coexist_disasm)
    om_wc = jg.parse_objdump_text(warm_plus_cold_disasm)

    min_ir = "define i64 @tinylamb_scalar_stage_warm() {\nentry:\n  ret i64 0\n}\n"
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_scalar_stage_dense_scalar-0.ll").write_text(
          min_ir, encoding="utf-8"
      )
      (d / "tinylamb_scalar_stage_dense_scalar-0.o").write_bytes(b"")
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [{
                  "name": "tinylamb_scalar_stage_dense_scalar-0",
                  "tag": "tinylamb_scalar_stage_dense_scalar",
                  "tier": "B",
                  "compiled": 1,
                  "executed": 5,
                  "rows": 5120,
              }],
          }),
          encoding="utf-8",
      )
      with mock.patch.object(jg, "_run_objdump", return_value=solo_warm_disasm):
        c_solo = jg.analyze_dump_dir("v2", d, objdump_bin="fake-objdump")

    me_ok = {"total": 0, "unjustified": 0}
    f_strict, _ = jg.evaluate_gate(
        "G5", {"v2": c_solo}, me_ok, strict_per_fn_rsp=True
    )

    c_caps_ok = _make_corpus("sql")
    c_caps_ok["max_fns_per_module_by_kind"] = {
        "reduce": 1,
        "group_agg": 1,
        "ht_probe": 1,
        "enc_codec": 1,
        "window": 2,
        "sort": 3,
        "encoded": 9,
    }
    f_caps_ok, _ = jg.evaluate_gate("G5", {"sql": c_caps_ok}, me_ok)

    c_caps_bad = _make_corpus("sql")
    c_caps_bad["max_fns_per_module_by_kind"] = {
        "reduce": 2,
        "group_agg": 2,
        "ht_probe": 2,
        "enc_codec": 2,
        "window": 3,
        "sort": 4,
    }
    f_caps_bad, _ = jg.evaluate_gate("G5", {"sql": c_caps_bad}, me_ok)
    f_caps_off, _ = jg.evaluate_gate(
        "G5", {"sql": c_caps_bad}, me_ok, max_fns_per_module=0
    )

    self.assertEqual(om_solo["hot_insns"], 25)
    self.assertEqual(om_solo["hot_rsp_refs"], 3)
    self.assertEqual(om_coexist["hot_insns"], 20)
    self.assertEqual(om_coexist["hot_rsp_refs"], 0)
    self.assertEqual(om_wc["hot_insns"], 25)
    self.assertEqual(om_wc["hot_rsp_refs"], 3)
    self.assertAlmostEqual(c_solo["hot_rsp_ratio_non_tier_d"], 0.12)
    self.assertEqual(
        c_solo["worst_hot_fns_non_tier_d"][0]["name"],
        "tinylamb_scalar_stage_warm$tl0",
    )
    self.assertTrue(
        any("tinylamb_scalar_stage_warm$tl0" in e for e in f_strict)
    )
    self.assertEqual(f_caps_ok, [])
    for expected in (
        "reduce max_fns/mod=2 > 1",
        "group_agg max_fns/mod=2 > 1",
        "ht_probe max_fns/mod=2 > 1",
        "enc_codec max_fns/mod=2 > 1",
        "window max_fns/mod=3 > 2",
        "sort max_fns/mod=4 > 3",
    ):
      self.assertTrue(any(expected in e for e in f_caps_bad), expected)
    self.assertEqual(f_caps_off, [])

  def test_w10_solo_gen_promoted_and_max_per_fn_rsp_thresholds(self):
    def _insns(n_rsp: int, n_plain: int) -> str:
      lines: list[str] = []
      off = 0
      for i in range(n_rsp):
        lines.append(
            f"  {off:x}: 48 8b 44 24 {i * 8:02x}\tmovq\t0x{i * 8:x}(%rsp), %rax"
        )
        off += 5
      for _ in range(n_plain):
        lines.append(f"  {off:x}: 48 01 c8\taddq\t%rcx, %rax")
        off += 3
      return "\n".join(lines)

    solo_gen_disasm = (
        "Disassembly of section .text:\n"
        "0000000000000000 <tinylamb_group_agg_exec_gen$tl3>:\n"
        + _insns(12, 106)
        + "\n"
    )
    coexist_gen_disasm = (
        "Disassembly of section .text:\n"
        "0000000000000000 <tinylamb_group_agg_exec$tl3>:\n"
        + _insns(0, 20)
        + "\n"
        "0000000000000100 <tinylamb_group_agg_exec_gen$tl3>:\n"
        + _insns(12, 106)
        + "\n"
    )
    gen_plus_cold_disasm = (
        "Disassembly of section .text:\n"
        "0000000000000000 <tinylamb_group_agg_exec_gen$tl3>:\n"
        + _insns(12, 106)
        + "\n"
        "0000000000000500 <tinylamb_group_agg_exec_cold$tl3>:\n"
        + _insns(10, 10)
        + "\n"
    )
    om_solo = jg.parse_objdump_text(solo_gen_disasm)
    om_coexist = jg.parse_objdump_text(coexist_gen_disasm)
    om_gc = jg.parse_objdump_text(gen_plus_cold_disasm)

    min_ir = (
        "define i64 @tinylamb_group_agg_exec_gen() {\nentry:\n  ret i64 0\n}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_group_agg-3.ll").write_text(min_ir, encoding="utf-8")
      (d / "tinylamb_group_agg-3.o").write_bytes(b"")
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [{
                  "name": "tinylamb_group_agg-3",
                  "tag": "tinylamb_group_agg",
                  "tier": "B",
                  "compiled": 1,
                  "executed": 5,
                  "rows": 4000,
              }],
          }),
          encoding="utf-8",
      )
      with mock.patch.object(jg, "_run_objdump", return_value=solo_gen_disasm):
        c_solo = jg.analyze_dump_dir("v3", d, objdump_bin="fake-objdump")

    me_ok = {"total": 0, "unjustified": 0}
    f_g5_default, _ = jg.evaluate_gate("G5", {"v3": c_solo}, me_ok)
    f_g5_strict, _ = jg.evaluate_gate(
        "G5", {"v3": c_solo}, me_ok, strict_per_fn_rsp=True
    )

    c_75 = _make_corpus("sql", hot_rsp_ratio=0.02)
    c_75["hot_rsp_max_ratio"] = 0.075
    c_75["worst_hot_fns"] = [{"name": "hot_75", "insns": 80, "rsp_ratio": 0.075}]
    c_85 = _make_corpus("sql", hot_rsp_ratio=0.02)
    c_85["hot_rsp_max_ratio"] = 0.085
    c_85["worst_hot_fns"] = [{"name": "hot_85", "insns": 80, "rsp_ratio": 0.085}]

    f_75_g5, _ = jg.evaluate_gate("G5", {"sql": c_75}, me_ok)
    f_85_g5, _ = jg.evaluate_gate("G5", {"sql": c_85}, me_ok)
    f_75_strict, _ = jg.evaluate_gate(
        "G5", {"sql": c_75}, me_ok, strict_per_fn_rsp=True
    )
    f_75_strict_override, _ = jg.evaluate_gate(
        "G5", {"sql": c_75}, me_ok, strict_per_fn_rsp=True, max_per_fn_rsp=0.10
    )
    f_75_custom, _ = jg.evaluate_gate(
        "G5", {"sql": c_75}, me_ok, max_per_fn_rsp=0.06
    )
    f_85_disabled, _ = jg.evaluate_gate(
        "G5", {"sql": c_85}, me_ok, max_per_fn_rsp=0.0
    )
    f_85_g1, _ = jg.evaluate_gate("G1", {"sql": c_85}, me_ok)
    f_85_g1_custom, _ = jg.evaluate_gate(
        "G1", {"sql": c_85}, me_ok, max_per_fn_rsp=0.08
    )

    self.assertEqual(om_solo["hot_insns"], 118)
    self.assertEqual(om_solo["hot_rsp_refs"], 12)
    self.assertEqual(om_coexist["hot_insns"], 20)
    self.assertEqual(om_coexist["hot_rsp_refs"], 0)
    self.assertEqual(om_gc["hot_insns"], 118)
    self.assertEqual(om_gc["hot_rsp_refs"], 12)
    self.assertAlmostEqual(
        c_solo["hot_rsp_ratio_non_tier_d"], round(12 / 118, 4)
    )
    self.assertEqual(
        c_solo["worst_hot_fns_non_tier_d"][0]["name"],
        "tinylamb_group_agg_exec_gen$tl3",
    )
    self.assertTrue(
        any(
            "tinylamb_group_agg_exec_gen$tl3" in e and "< 8.00%" in e
            for e in f_g5_default
        )
    )
    self.assertTrue(
        any(
            "tinylamb_group_agg_exec_gen$tl3" in e and "< 5.00%" in e
            for e in f_g5_strict
        )
    )
    self.assertEqual(f_75_g5, [])
    self.assertTrue(any("hot_85" in e and "< 8.00%" in e for e in f_85_g5))
    self.assertTrue(any("hot_75" in e and "< 5.00%" in e for e in f_75_strict))
    self.assertTrue(
        any("hot_75" in e and "< 5.00%" in e for e in f_75_strict_override)
    )
    self.assertTrue(any("hot_75" in e and "< 6.00%" in e for e in f_75_custom))
    self.assertEqual(f_85_disabled, [])
    self.assertEqual(f_85_g1, [])
    self.assertTrue(any("hot_85" in e and "< 8.00%" in e for e in f_85_g1_custom))

  def test_scalar_stage_alloca_and_hot_loop_volatile_loads(self):
    slice_ir = (
        "define i64 @tinylamb_scalar_stage_warm(ptr %0) {\n"
        "entry:\n"
        "  %s = alloca [12 x i64], align 8\n"
        "  %r = call i64 @tinylamb_scalar_stage_slice(ptr %s)\n"
        "  ret i64 %r\n"
        "}\n"
        "define internal i64 @tinylamb_scalar_stage_slice(ptr %0) {\n"
        "entry:\n"
        "  %e = load volatile ptr, ptr %0, align 8\n"
        "  br label %loop\n"
        "loop:                         ; preds = %loop, %entry\n"
        "  %i = phi i64 [ 0, %entry ], [ %n, %loop ]\n"
        "  %a = load volatile ptr, ptr %0, align 8\n"
        "  %b = load volatile ptr, ptr %0, align 8  ; load volatile\n"
        "  %n = add i64 %i, 1\n"
        "  %c = icmp ult i64 %n, 64\n"
        "  br i1 %c, label %loop, label %done\n"
        "done:\n"
        "  %z = load volatile i64, ptr %0, align 8\n"
        "  ret i64 %z\n"
        "}\n"
    )
    concat_ir = (
        "define i64 @tinylamb_scalar_stage(ptr %0) {\n"
        "  %7 = alloca [5 x ptr], align 8\n"
        "  %8 = call preserve_mostcc { ptr, i64 } @TinylambConcatN(ptr %0, "
        "i32 5, ptr nonnull @lf, ptr nonnull %7), !noalias !9\n"
        "  ret i64 0\n"
        "}\n"
    )
    lazy_ir = (
        "define i64 @tinylamb_group_agg_exec(ptr %0) {\n"
        "entry:\n"
        "  br label %ga.ul\n"
        "ga.ul:\n"
        "  %i = phi i64 [ 0, %entry ], [ %n, %ga.ul.n ]\n"
        "  %p = load volatile ptr, ptr %0, align 8\n"
        "  br i1 true, label %ga.ul.n, label %reject\n"
        "reject:\n"
        "  %q = load volatile i64, ptr %0, align 8\n"
        "  br label %ga.ul.n\n"
        "ga.ul.n:\n"
        "  %n = add i64 %i, 1\n"
        "  %c = icmp ult i64 %n, 64\n"
        "  br i1 %c, label %ga.ul, label %done\n"
        "done:\n"
        "  ret i64 0\n"
        "}\n"
    )
    me_ok = {"total": 0, "unjustified": 0}

    def _analyze(tag: str, ir: str, tier: str) -> dict:
      with tempfile.TemporaryDirectory() as td:
        d = Path(td)
        (d / f"{tag}-0.ll").write_text(ir, encoding="utf-8")
        (d / "jit_stats-1.json").write_text(
            json.dumps({
                "schema": 1,
                "kernels": [{
                    "name": f"{tag}-0", "tag": tag, "tier": tier,
                    "compiled": 1, "executed": 1, "rows": 64,
                }],
            }),
            encoding="utf-8",
        )
        return jg.analyze_dump_dir("sql", d, objdump_bin=None)

    warm = _analyze("tinylamb_scalar_stage_warm", slice_ir, "B")
    warm_d = _analyze("tinylamb_scalar_stage_warm", slice_ir, "D")
    concat = _analyze("tinylamb_scalar_stage", concat_ir, "B")
    agg = _analyze("tinylamb_group_agg", lazy_ir, "A")
    f_warm, notes = jg.evaluate_gate("G5", {"sql": warm}, me_ok)
    f_warm_g4, _ = jg.evaluate_gate("G4", {"sql": warm}, me_ok)
    f_warm_d, _ = jg.evaluate_gate("G5", {"sql": warm_d}, me_ok)
    f_concat, _ = jg.evaluate_gate("G5", {"sql": concat}, me_ok)
    f_agg, _ = jg.evaluate_gate("G5", {"sql": agg}, me_ok)
    summary = jg.format_summary({
        "gate": "G5",
        "ok": not f_warm,
        "corpora": {"sql": warm},
        "notes": notes,
        "failures": f_warm,
    })

    # The scratch is counted although `_warm` is not a hot suffix, and only the
    # two loads the loop repeats are.
    self.assertEqual(warm["totals"]["non_tier_d_alloca"], 1)
    self.assertEqual(warm["totals"]["scalar_stage_alloca"], 1)
    self.assertEqual(warm["totals"]["hot_loop_volatile_loads"], 2)
    self.assertEqual(
        warm["scalar_stage_alloca_mods"], ["tinylamb_scalar_stage_warm-0"]
    )
    self.assertTrue(
        any(
            "scalar_stage alloca_post=1" in e
            and "tinylamb_scalar_stage_warm-0" in e
            for e in f_warm
        )
    )
    self.assertIn("alloca=1(ss=1) vol_loads=2 ", summary)
    self.assertFalse(any("alloca_post" in e for e in f_warm_g4))
    # The operand array of a runtime helper is reported, not rejected.
    self.assertEqual(concat["totals"]["non_tier_d_alloca"], 1)
    self.assertEqual(concat["totals"]["scalar_stage_alloca"], 0)
    self.assertFalse(any("alloca_post" in e for e in f_concat))
    # Tier D keeps its allocas: `mem2reg` alone does not remove them all.
    self.assertEqual(warm_d["totals"]["alloca_post"], 1)
    self.assertEqual(warm_d["totals"]["scalar_stage_alloca"], 0)
    self.assertFalse(any("alloca_post" in e for e in f_warm_d))
    # Descriptor reads of row-atomic lazy sums are reported, not rejected.
    self.assertEqual(agg["totals"]["hot_loop_volatile_loads"], 1)
    self.assertFalse(any("volatile" in e or "alloca" in e for e in f_agg))

  def test_g5_embedded_bitcode_helper_inlining(self) -> None:
    pre_ir = (
        "define i64 @tinylamb_ht_probe_stage(ptr %0, ptr %1) {\n"
        "entry:\n"
        "  %h = call i64 @TinylambBcHashInt64(i64 42)\n"
        "  %eq = call i64 @TinylambBcSliceEq(ptr %0, ptr %1)\n"
        "  %r = add i64 %h, %eq\n"
        "  ret i64 %r\n"
        "}\n"
    )
    post_inlined = (
        "define i64 @tinylamb_ht_probe_stage(ptr %0, ptr %1) {\n"
        "entry:\n"
        "  ret i64 1\n"
        "}\n"
    )
    post_residual = (
        "define i64 @tinylamb_ht_probe_stage(ptr %0, ptr %1) {\n"
        "entry:\n"
        "  %h = call i64 @TinylambBcHashInt64(i64 42)\n"
        "  ret i64 %h\n"
        "}\n"
    )
    me_ok = {"total": 0, "unjustified": 0}

    def _run(post_ir: str, tier: str) -> tuple[dict, list[str], str]:
      with tempfile.TemporaryDirectory() as td:
        d = Path(td)
        stem = "tinylamb_ht_probe_stage-0"
        (d / f"{stem}.pre.ll").write_text(pre_ir, encoding="utf-8")
        (d / f"{stem}.ll").write_text(post_ir, encoding="utf-8")
        (d / "jit_stats-1.json").write_text(
            json.dumps({
                "schema": 1,
                "kernels": [{
                    "name": stem,
                    "tag": "tinylamb_ht_probe_stage",
                    "tier": tier,
                    "compiled": 1,
                    "executed": 1,
                    "rows": 128,
                }],
            }),
            encoding="utf-8",
        )
        c = jg.analyze_dump_dir("sql", d, objdump_bin=None)
        fails, notes = jg.evaluate_gate("G5", {"sql": c}, me_ok)
        summary = jg.format_summary({
            "gate": "G5",
            "ok": not fails,
            "corpora": {"sql": c},
            "notes": notes,
            "failures": fails,
        })
        return c, fails, summary

    c_ok, f_ok, s_ok = _run(post_inlined, "A")
    self.assertEqual(c_ok["totals"]["bc_calls_pre"], 2)
    self.assertEqual(c_ok["totals"]["bc_calls_post"], 0)
    self.assertEqual(c_ok["totals"]["bc_calls_inlined"], 2)
    self.assertFalse(any("embedded-bitcode" in e for e in f_ok))
    self.assertIn("bc_inl=2(res=0)", s_ok)

    c_bad, f_bad, s_bad = _run(post_residual, "A")
    self.assertEqual(c_bad["totals"]["bc_calls_pre"], 2)
    self.assertEqual(c_bad["totals"]["bc_calls_post"], 1)
    self.assertEqual(c_bad["totals"]["bc_calls_inlined"], 1)
    self.assertTrue(
        any(
            "residual embedded-bitcode helper calls=1" in e
            and "tinylamb_ht_probe_stage-0:tinylamb_ht_probe_stage" in e
            for e in f_bad
        )
    )
    self.assertIn("bc_inl=1(res=1)", s_bad)

    # Diagnostic Tier D (O0) does not inline bitcode helpers and is exempt.
    c_td, f_td, _ = _run(post_residual, "D")
    self.assertEqual(c_td["totals"]["bc_calls_post"], 0)
    self.assertFalse(any("embedded-bitcode" in e for e in f_td))

  def test_scale_up_report_volatile_and_unhoisted_descriptor_loads(self) -> None:
    clean_ir = (
        "define i64 @clean_fn(ptr readonly %desc, ptr %data, i64 %n) {\n"
        "entry:\n"
        "  %fp = getelementptr i8, ptr %desc, i64 8\n"
        "  %arr = load ptr, ptr %fp\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %ni, %loop ]\n"
        "  %ep = getelementptr i64, ptr %arr, i64 %i\n"
        "  %v = load i64, ptr %ep\n"
        "  %ni = add i64 %i, 1\n"
        "  %c = icmp ult i64 %ni, %n\n"
        "  br i1 %c, label %loop, label %exit\n"
        "exit:\n"
        "  ret i64 %v\n"
        "}\n"
    )
    dirty_ir = (
        "define i64 @dirty_fn(ptr readonly %desc, ptr %mut, i64 %n) {\n"
        "entry:\n"
        "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
        "  %f1 = getelementptr i8, ptr %desc, i64 16\n"
        "  %f2 = getelementptr i8, ptr %desc, i64 24\n"
        "  %out_vol = load volatile i64, ptr %f0\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %ni, %latch ]\n"
        "  %vl1 = load volatile ptr, ptr %f0\n"
        "  %dom_ld = load i64, ptr %f1\n"
        "  store i64 %i, ptr %mut\n"
        "  %mut_ld = load i64, ptr %mut\n"
        "  %ep = getelementptr i64, ptr %vl1, i64 %i\n"
        "  %elem = load i64, ptr %ep\n"
        "  %cond = icmp eq i64 %i, 0\n"
        "  br i1 %cond, label %lazy.exact, label %latch\n"
        "lazy.exact:\n"
        "  %cond_ld = load ptr, ptr %f2\n"
        "  %chain_ld = load i64, ptr %cond_ld\n"
        "  %vl2 = load volatile i64, ptr %cond_ld\n"
        "  %rc = call i64 @TinylambExactAddBits(ptr %cond_ld, i64 %chain_ld) readonly\n"
        "  br label %latch\n"
        "latch:\n"
        "  %ni = add i64 %i, 1\n"
        "  %c = icmp ult i64 %ni, %n\n"
        "  br i1 %c, label %loop, label %exit\n"
        "exit:\n"
        "  ret i64 %dom_ld\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_scalar_stage-0.ll").write_text(clean_ir, encoding="utf-8")
      (d / "tinylamb_group_agg-1.ll").write_text(dirty_ir, encoding="utf-8")
      (d / "tinylamb_group_agg-2.ll").write_text(dirty_ir, encoding="utf-8")
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {
                      "name": "tinylamb_scalar_stage-0",
                      "tag": "tinylamb_scalar_stage",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 16,
                  },
                  {
                      "name": "tinylamb_group_agg-1",
                      "tag": "tinylamb_group_agg",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 16,
                  },
                  {
                      "name": "tinylamb_group_agg-2",
                      "tag": "tinylamb_group_agg",
                      "tier": "D",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 16,
                  },
              ],
          }),
          encoding="utf-8",
      )
      c = jg.analyze_dump_dir("sql", d, objdump_bin=None)
      su, strict_fails = jg.build_scale_up_report(
          {"sql": c},
          stats_paths_by_label={"sql": []},
          log_paths_by_label={"sql": []},
          strict=True,
      )

    s = su["corpora"]["sql"]
    vl = s["hot_loop_load_volatile"]
    self.assertEqual(vl["total"], 6)
    self.assertEqual(vl["in_loops"], 4)
    self.assertEqual(vl["in_loops_non_tier_d"], 2)
    self.assertNotIn("tinylamb_scalar_stage-0", vl["by_file"])
    self.assertEqual(vl["by_file"]["tinylamb_group_agg-1"]["in_loops"], 2)
    self.assertEqual(vl["by_file"]["tinylamb_group_agg-1"]["total"], 3)
    self.assertEqual(vl["by_file"]["tinylamb_group_agg-2"]["tier"], "D")

    ud = s["unhoisted_descriptor_loads"]
    # Each dirty_fn has 3 unhoisted descriptor loads: %dom_ld, %cond_ld, %chain_ld.
    # %mut_ld and %elem must NOT be flagged.
    self.assertEqual(ud["total"], 6)
    self.assertEqual(ud["non_tier_d_total"], 3)
    self.assertEqual(ud["dominates_latch"], 2)
    self.assertEqual(ud["conditional_in_loop"], 4)
    self.assertEqual(ud["in_cold_bb"], 4)
    self.assertNotIn("tinylamb_scalar_stage-0", ud["by_file"])
    self.assertTrue(any("hot_loop_load_volatile=2" in e for e in strict_fails))
    self.assertTrue(
        any("unhoisted_descriptor_loads=3" in e for e in strict_fails)
    )

  def test_scale_up_report_l25_markers_and_stats(self) -> None:
    handwritten_ir = (
        "define i64 @tinylamb_ht_probe_star_step_direct(ptr readonly %0) {\n"
        "entry:\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  ret i64 0\n"
        "}\n"
        '!1 = !{!"mbuf", !2}\n'
    )
    auto_l25_ir = (
        "define i64 @tinylamb_ht_probe_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  br label %p.am.go\n"
        "p.am.go:\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  br label %p.mbuf_v\n"
        "p.mbuf_v:\n"
        "  br label %p.am.x\n"
        "p.am.x:\n"
        "  ret i64 0\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_ht_probe_star_step_direct-0.ll").write_text(
          handwritten_ir, encoding="utf-8"
      )
      c = jg.analyze_dump_dir("sql", d, objdump_bin=None)
      su_none, _ = jg.build_scale_up_report(
          {"sql": c},
          stats_paths_by_label={"sql": []},
          log_paths_by_label={"sql": []},
      )
      l25_none = su_none["corpora"]["sql"]["l25_auto_amac_mbuf"]
      self.assertFalse(l25_none["present"])
      self.assertEqual(l25_none["stats_status"], "unavailable")
      self.assertIsNone(l25_none["stats_count"])
      self.assertEqual(l25_none["ir_prefetch_calls"], 1)
      self.assertEqual(len(l25_none["ir_mbuf_metadata_modules"]), 1)
      self.assertEqual(l25_none["ir_l25_marker_modules"], [])

      stats_sub = d / "scale_up_sub.json"
      stats_sub.write_text(
          json.dumps({
              "lamb_ssa": {
                  "amac_loops_lowered": 2,
                  "micro_buffers_inserted": 1,
              }
          }),
          encoding="utf-8",
      )
      su_sub, _ = jg.build_scale_up_report(
          {"sql": c},
          stats_paths_by_label={"sql": [stats_sub]},
          log_paths_by_label={"sql": []},
      )
      l25_sub = su_sub["corpora"]["sql"]["l25_auto_amac_mbuf"]
      self.assertTrue(l25_sub["present"])
      self.assertEqual(l25_sub["stats_status"], "available")
      self.assertEqual(l25_sub["stats_count"], 3)
      self.assertEqual(l25_sub["amac_loops_lowered"], 2)
      self.assertEqual(l25_sub["micro_buffers_inserted"], 1)

      # Explicit L25 must not double-count amac_loops_lowered / micro_buffers_inserted.
      stats_explicit = d / "scale_up_explicit.json"
      stats_explicit.write_text(
          json.dumps({
              "scale_up": {
                  "L25": 3,
                  "amac_loops_lowered": 2,
                  "micro_buffers_inserted": 1,
              }
          }),
          encoding="utf-8",
      )
      su_exp, _ = jg.build_scale_up_report(
          {"sql": c},
          stats_paths_by_label={"sql": [stats_explicit]},
          log_paths_by_label={"sql": []},
      )
      self.assertEqual(
          su_exp["corpora"]["sql"]["l25_auto_amac_mbuf"]["stats_count"], 3
      )

      (d / "tinylamb_ht_probe_stage-1.ll").write_text(
          auto_l25_ir, encoding="utf-8"
      )
      su_ir, _ = jg.build_scale_up_report(
          {"sql": c},
          stats_paths_by_label={"sql": []},
          log_paths_by_label={"sql": []},
      )
      l25_ir = su_ir["corpora"]["sql"]["l25_auto_amac_mbuf"]
      self.assertTrue(l25_ir["present"])
      self.assertEqual(
          l25_ir["ir_l25_marker_modules"], ["tinylamb_ht_probe_stage-1"]
      )
      self.assertEqual(
          l25_ir["ir_mbuf_label_fns"],
          ["tinylamb_ht_probe_stage-1:tinylamb_ht_probe_stage"],
      )
      self.assertEqual(
          l25_ir["ir_amac_state_machine_fns"],
          ["tinylamb_ht_probe_stage-1:tinylamb_ht_probe_stage"],
      )

  def test_l25_amac_and_mbuf_ir_marker_variants_and_negatives(self) -> None:
    positives = {
        "nodot_go": (
            "define i64 @f_nodot_go(ptr %0) {\n"
            "entry:\n"
            "  br label %ga.ck.uf.am.go274\n"
            "ga.ck.uf.am.go274:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ret i64 0\n"
            "}\n",
            ["f_nodot_go"],
            [],
        ),
        "folded_single_go": (
            "define i64 @f_folded_go(ptr %0) {\n"
            "entry:\n"
            "  br label %ec.sl.am.go\n"
            "ec.sl.am.go:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ret i64 0\n"
            "}\n",
            ["f_folded_go"],
            [],
        ),
        "folded_single_exit": (
            "define i64 @f_folded_x(ptr %0) {\n"
            "entry:\n"
            "  br label %ec.sl.am.x\n"
            "ec.sl.am.x:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ret i64 0\n"
            "}\n",
            ["f_folded_x"],
            [],
        ),
        "dotted_go": (
            "define i64 @f_dotted_go(ptr %0) {\n"
            "entry:\n"
            "  br label %ga.am.go.1\n"
            "ga.am.go.1:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ret i64 0\n"
            "}\n",
            ["f_dotted_go"],
            [],
        ),
        "folded_stage_body": (
            "define i64 @f_stage_body(ptr %0) {\n"
            "entry:\n"
            "  br label %ec.sl.am.s1.j12\n"
            "ec.sl.am.s1.j12:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ret i64 0\n"
            "}\n",
            ["f_stage_body"],
            [],
        ),
        "nodot_mbuf": (
            "define i64 @f_nodot_mbuf(ptr %0) {\n"
            "entry:\n"
            "  br label %ga.mbuf_v42\n"
            "ga.mbuf_v42:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ret i64 0\n"
            "}\n",
            [],
            ["f_nodot_mbuf"],
        ),
        "mbuf_sublabels_and_cfg": (
            "define i64 @f_mbuf_sub(ptr %0) {\n"
            "entry:\n"
            "  br label %inner.mbuf_v.b\n"
            "inner.mbuf_v.b:\n"
            "  br label %inner.mbuf_t.h.preheader\n"
            "inner.mbuf_t.h.preheader:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ret i64 0\n"
            "}\n",
            [],
            ["f_mbuf_sub"],
        ),
        "while_chain_sublabels_and_cfg": (
            "define i64 @f_wc_sub(ptr %0) {\n"
            "entry:\n"
            "  br label %lp.am.ring.b\n"
            "lp.am.ring.b:\n"
            "  br label %lp.am.init.h\n"
            "lp.am.init.h:\n"
            "  br label %lp.am.fill.t\n"
            "lp.am.fill.t:\n"
            "  br label %lp.am.stepchk.e\n"
            "lp.am.stepchk.e:\n"
            "  br label %lp.am.done.m\n"
            "lp.am.done.m:\n"
            "  br label %lp.am.reinj.t\n"
            "lp.am.reinj.t:\n"
            "  br label %lp.am.ret.t\n"
            "lp.am.ret.t:\n"
            "  br label %lp.am.ret.skip.d\n"
            "lp.am.ret.skip.d:\n"
            "  br label %ga.ck.uf.am.go274.loopexit\n"
            "ga.ck.uf.am.go274.loopexit:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ret i64 0\n"
            "}\n",
            ["f_wc_sub"],
            [],
        ),
        "label_ref_only": (
            "define i64 @f_label_ref(ptr %0) {\n"
            "entry:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  br label %ga.ck.uf.am.go274\n"
            "}\n",
            ["f_label_ref"],
            [],
        ),
        "loop_metadata": (
            "define i64 @f_md(ptr %0) {\n"
            "entry:\n"
            "  br label %loop\n"
            "loop:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  br label %loop, !llvm.loop !10\n"
            "}\n"
            "define i64 @f_mbuf_md(ptr %0) {\n"
            "entry:\n"
            "  br label %loop\n"
            "loop:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  br label %loop, !llvm.loop !20\n"
            "}\n"
            "!10 = distinct !{!10, !11}\n"
            '!11 = !{!"tinylamb.l25.amac"}\n'
            "!20 = distinct !{!20, !21}\n"
            '!21 = !{!"tinylamb.l25.mbuf"}\n',
            ["f_md"],
            ["f_mbuf_md"],
        ),
    }
    for name, (ir, want_amac, want_mbuf) in positives.items():
      res = jg._detect_l25_ir_markers(ir)
      self.assertEqual(res["amac_state_machine_fns"], want_amac, name)
      self.assertEqual(res["mbuf_label_fns"], want_mbuf, name)
      self.assertTrue(res["has_l25_ir_marker"], name)

    negatives = {
        "unrelated_param_good_and_stream_go": (
            "define i64 @f_neg(ptr %0) {\n"
            "entry:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  br label %param_good\n"
            "param_good:\n"
            "  br label %stream.go\n"
            "stream.go:\n"
            "  br label %foo.am.good\n"
            "foo.am.good:\n"
            "  br label %foo.am.go.next\n"
            "foo.am.go.next:\n"
            "  br label %foo.mbuf_val\n"
            "foo.mbuf_val:\n"
            "  br label %foo.mbuf_v.extra\n"
            "foo.mbuf_v.extra:\n"
            "  br label %foo.mbuf_v.b.extra\n"
            "foo.mbuf_v.b.extra:\n"
            "  ret i64 0\n"
            "}\n"
        ),
        "md_ref_inside_string_literal": (
            "define i64 @f_md_str(ptr %0) {\n"
            "entry:\n"
            "  br label %loop\n"
            "loop:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  br label %loop, !llvm.loop !10\n"
            "}\n"
            '!10 = distinct !{!10, !"fake !11"}\n'
            '!11 = !{!"tinylamb.l25.amac"}\n'
        ),
        "comment_and_string_literals": (
            '@s = private constant [24 x i8] c"label %ga.ck.uf.am.go1\\00"\n'
            '@m = private constant [20 x i8] c"label %ga.mbuf_v42\\00"\n'
            "define i64 @f_comment(ptr %0) {\n"
            "entry:\n"
            "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
            "  ; ga.ck.uf.am.go274:\n"
            "  ; br label %ga.ck.uf.am.go274\n"
            "  ; ga.mbuf_v1:\n"
            "  %p = getelementptr [24 x i8], ptr @s, i64 0, i64 0\n"
            '  call void @log(ptr c"ga.ck.uf.am.go274: label %ga.mbuf_v1")\n'
            "  ret i64 0\n"
            "}\n"
            '!1 = !{!"unrelated"} ; !"tinylamb.l25.amac"\n'
            '!2 = !{!"tinylamb.l25.amac"}\n'
        ),
    }
    for name, ir in negatives.items():
      res = jg._detect_l25_ir_markers(ir)
      self.assertEqual(res["amac_state_machine_fns"], [], name)
      self.assertEqual(res["mbuf_label_fns"], [], name)
      self.assertFalse(res["has_l25_ir_marker"], name)

  def test_scale_up_cli_report_only_strict_and_g5_unchanged(self) -> None:
    clean_ir = (
        "define i64 @tinylamb_scalar_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_scalar_stage-0.ll").write_text(clean_ir, encoding="utf-8")
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [{
                  "name": "tinylamb_scalar_stage-0",
                  "tag": "tinylamb_scalar_stage",
                  "tier": "A",
                  "compiled": 1,
                  "executed": 1,
                  "rows": 32,
              }],
          }),
          encoding="utf-8",
      )
      dead_stats = d / "dead_stats.json"
      dead_stats.write_text(
          json.dumps({"scale_up": {"L25": 0, "E21": 2, "E22": 0, "K16": 1}}),
          encoding="utf-8",
      )
      dead_log = d / "explain.log"
      dead_log.write_text(
          "K17=0 partition_chains=3/4\n", encoding="utf-8"
      )
      rep_json = d / "report.json"

      # Default invocation must NOT add scale_up_report.
      rc_default = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_default, 0)
      default_data = json.loads(rep_json.read_text(encoding="utf-8"))
      self.assertNotIn("scale_up_report", default_data)

      # Report-only mode exits 0 even with dead passes.
      rc_report = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-json",
          str(dead_stats),
          "--stats-log",
          str(dead_log),
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_report, 0)
      rep_data = json.loads(rep_json.read_text(encoding="utf-8"))
      dp = rep_data["scale_up_report"]["corpora"]["default"][
          "dead_pass_counters"
      ]
      self.assertEqual(
          dp["counters"],
          {"L25": 0, "E21": 2, "E22": 0, "K16": 1, "K17": 0, "L12": 3},
      )
      self.assertEqual(dp["dead_passes"], ["L25", "E22", "K17"])
      self.assertEqual(dp["unavailable_rules"], [])

      # Strict mode fails when dead passes exist.
      rc_strict_fail = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          str(dead_stats),
          "--stats-log",
          str(dead_log),
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_strict_fail, 1)
      strict_data = json.loads(rep_json.read_text(encoding="utf-8"))
      self.assertTrue(
          any("dead_passes=['L25', 'E22', 'K17']" in e for e in strict_data["failures"])
      )

      # Strict mode fails when ir_l25_marker_modules is empty even if counters > 0.
      live_stats = d / "live_stats.json"
      live_stats.write_text(
          json.dumps({
              "scale_up": {
                  "L25": 1,
                  "E21": 2,
                  "E22": 1,
                  "K16": 1,
                  "K17": 1,
                  "L12": 1,
              }
          }),
          encoding="utf-8",
      )
      rc_strict_no_marker = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          str(live_stats),
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_strict_no_marker, 1)
      no_marker_data = json.loads(rep_json.read_text(encoding="utf-8"))
      self.assertTrue(
          any(
              "ir_l25_marker_modules is empty" in e
              for e in no_marker_data["failures"]
          )
      )

      # Strict mode passes when all tracked rules fired, L25 IR marker exists,
      # and IR is clean.
      (d / "tinylamb_ht_probe_stage-1.ll").write_text(
          "define i64 @tinylamb_ht_probe_stage(ptr readonly %0) {\n"
          "entry:\n"
          "  br label %p.am.go\n"
          "p.am.go:\n"
          "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
          "  ret i64 0\n"
          "}\n",
          encoding="utf-8",
      )
      rc_strict_ok = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          str(live_stats),
      ])
      self.assertEqual(rc_strict_ok, 0)

      # Malformed --stats-json fails cleanly with exit 2.
      bad_json = d / "bad.json"
      bad_json.write_text("{not valid json", encoding="utf-8")
      rc_bad = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-json",
          str(bad_json),
      ])
      self.assertEqual(rc_bad, 2)

      # NaN / Infinity in --stats-json fails cleanly with exit 2.
      nan_json = d / "nan.json"
      nan_json.write_text('{"scale_up": {"L25": NaN}}', encoding="utf-8")
      rc_nan = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-json",
          str(nan_json),
      ])
      self.assertEqual(rc_nan, 2)

      inf_json = d / "inf.json"
      inf_json.write_text('{"scale_up": {"E21": Infinity}}', encoding="utf-8")
      rc_inf = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-json",
          str(inf_json),
      ])
      self.assertEqual(rc_inf, 2)

      # Non-jit_stats JSON (e.g. compiled: null) must not crash _load_jit_stats_full.
      non_ks_json = d / "non_ks.json"
      non_ks_json.write_text(
          '{"name": "x", "compiled": null, "scale_up": {"L25": 1, "E21": 1, '
          '"E22": 1, "K16": 1, "K17": 1, "L12": 1}}',
          encoding="utf-8",
      )
      rc_non_ks = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-json",
          str(non_ks_json),
      ])
      self.assertEqual(rc_non_ks, 0)

      # --stats-log must not double-count explicit L25/L12 with sub-counters/aliases.
      dedup_log = d / "dedup.log"
      dedup_log.write_text(
          "L25=2 amac_loops_lowered=2 micro_buffers_inserted=0 "
          "L12=3 partition_chains_wired=3 partition_chains=3/4 "
          "E21=1 E22=1 K16=1 K17=1\n",
          encoding="utf-8",
      )
      rc_dedup = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-log",
          str(dedup_log),
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_dedup, 0)
      dedup_dp = json.loads(rep_json.read_text(encoding="utf-8"))[
          "scale_up_report"
      ]["corpora"]["default"]["dead_pass_counters"]
      self.assertEqual(dedup_dp["counters"]["L25"], 2)
      self.assertEqual(dedup_dp["counters"]["L12"], 3)

      # Negative counters must be treated as dead (report-only 0, strict 1).
      neg_json = d / "neg.json"
      neg_json.write_text(
          json.dumps({
              "scale_up": {
                  "L25": 1,
                  "E21": 1,
                  "E22": 1,
                  "K16": -1,
                  "K17": 1,
                  "L12": 1,
              }
          }),
          encoding="utf-8",
      )
      rc_neg_ro = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-json",
          str(neg_json),
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_neg_ro, 0)
      self.assertEqual(
          json.loads(rep_json.read_text(encoding="utf-8"))["scale_up_report"][
              "corpora"
          ]["default"]["dead_pass_counters"]["dead_passes"],
          ["K16"],
      )
      rc_neg_strict = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          str(neg_json),
      ])
      self.assertEqual(rc_neg_strict, 1)

      # Missing explicit --stats-json / --stats-log fail closed with exit 2.
      rc_miss_json = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-json",
          str(d / "does_not_exist.json"),
      ])
      self.assertEqual(rc_miss_json, 2)
      rc_miss_log = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-log",
          str(d / "does_not_exist.log"),
      ])
      self.assertEqual(rc_miss_log, 2)

  def test_scale_up_kernels_schema_and_tier_d_exclusion(self) -> None:
    clean_ir = (
        "define i64 @tinylamb_scalar_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_scalar_stage-0.ll").write_text(clean_ir, encoding="utf-8")
      rep_json = d / "report.json"

      # Per-kernel lamb_ssa/scale_up merged; Tier D skipped; explicit L25/L12
      # not double-counted against aliases or top-level rollups.
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "scale_up": {"E21": 2, "L25": 99},
              "kernels": [
                  {
                      "name": "tinylamb_scalar_stage-0",
                      "tag": "tinylamb_scalar_stage",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 1,
                      "lamb_ssa": {
                          "amac_loops_lowered": 3,
                          "micro_buffers_inserted": 2,
                      },
                  },
                  {
                      "name": "tinylamb_group_agg-1",
                      "tag": "tinylamb_group_agg",
                      "tier": "B",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 1,
                      "scale_up": {
                          "L25": 4,
                          "amac_loops_lowered": 1,
                          "L12": 2,
                          "partition_chains_wired": 2,
                      },
                  },
                  {
                      "name": "tinylamb_diag-2",
                      "tag": "tinylamb_diag",
                      "tier": "D",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 1,
                      "lamb_ssa": {
                          "amac_loops_lowered": 50,
                          "micro_buffers_inserted": 50,
                      },
                      "scale_up": {"K16": 7, "E22": 9},
                  },
              ],
          }),
          encoding="utf-8",
      )
      rc = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc, 0)
      su = json.loads(rep_json.read_text(encoding="utf-8"))["scale_up_report"][
          "corpora"
      ]["default"]
      l25 = su["l25_auto_amac_mbuf"]
      dp = su["dead_pass_counters"]
      self.assertTrue(l25["present"])
      self.assertEqual(l25["stats_status"], "available")
      self.assertEqual(l25["stats_count"], 9)
      self.assertEqual(l25["amac_loops_lowered"], 4)
      self.assertEqual(l25["micro_buffers_inserted"], 2)
      self.assertEqual(dp["counters"]["E21"], 2)
      self.assertEqual(dp["counters"]["L12"], 2)
      self.assertIsNone(dp["counters"]["K16"])
      self.assertIsNone(dp["counters"]["E22"])

      # Tier D must not mask a dead Tier A pass (even in JSONL).
      jsonl_dir = d / "tier_d_mask"
      jsonl_dir.mkdir()
      (jsonl_dir / "tinylamb_scalar_stage-0.ll").write_text(
          clean_ir, encoding="utf-8"
      )
      (jsonl_dir / "jit_stats-2.jsonl").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {
                      "name": "tinylamb_scalar_stage-0",
                      "tier": "A",
                      "lamb_ssa": {"amac_loops_lowered": 0},
                  },
                  {
                      "name": "tinylamb_diag-1",
                      "tier": "D",
                      "lamb_ssa": {"amac_loops_lowered": 10},
                  },
              ],
          })
          + "\n",
          encoding="utf-8",
      )
      rc_mask = jg.main([
          "--dump-dir",
          str(jsonl_dir),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_mask, 0)
      mask_dp = json.loads(rep_json.read_text(encoding="utf-8"))[
          "scale_up_report"
      ]["corpora"]["default"]["dead_pass_counters"]
      self.assertEqual(mask_dp["counters"]["L25"], 0)
      self.assertEqual(mask_dp["dead_passes"], ["L25"])

      # Top-level l25_stats must not leak when non-Tier-D kernels[] own L25.
      for sub_name, payload, want_amac, want_mbuf in (
          (
              "l25_sub_partial_leak.json",
              {
                  "lamb_ssa": {
                      "amac_loops_lowered": 3,
                      "micro_buffers_inserted": 7,
                  },
                  "kernels": [
                      {"tier": "A", "lamb_ssa": {"amac_loops_lowered": 2}}
                  ],
              },
              2,
              None,
          ),
          (
              "l25_sub_explicit_leak.json",
              {
                  "lamb_ssa": {"amac_loops_lowered": 50},
                  "kernels": [{"tier": "A", "scale_up": {"L25": 2}}],
              },
              None,
              None,
          ),
      ):
        sub_dir = d / sub_name.removesuffix(".json")
        sub_dir.mkdir()
        (sub_dir / "tinylamb_scalar_stage-0.ll").write_text(
            clean_ir, encoding="utf-8"
        )
        (sub_dir / "jit_stats-1.json").write_text(
            json.dumps(payload), encoding="utf-8"
        )
        rc_sub = jg.main([
            "--dump-dir",
            str(sub_dir),
            "--skip-source-scan",
            "--skip-objdump",
            "--scale-up-report",
            "--json",
            str(rep_json),
        ])
        self.assertEqual(rc_sub, 0, sub_name)
        l25_sub = json.loads(rep_json.read_text(encoding="utf-8"))[
            "scale_up_report"
        ]["corpora"]["default"]["l25_auto_amac_mbuf"]
        self.assertEqual(l25_sub["stats_count"], 2, sub_name)
        self.assertEqual(l25_sub["amac_loops_lowered"], want_amac, sub_name)
        self.assertEqual(l25_sub["micro_buffers_inserted"], want_mbuf, sub_name)

      # Tier-D-only rules must not leak via top-level rollups, while unrelated
      # top-level rules (e.g. E21) remain kept.
      td_rollup_dir = d / "tier_d_rollup"
      td_rollup_dir.mkdir()
      (td_rollup_dir / "tinylamb_scalar_stage-0.ll").write_text(
          clean_ir, encoding="utf-8"
      )
      (td_rollup_dir / "jit_stats-1.json").write_text(
          json.dumps({
              "scale_up": {"L25": 50, "E21": 3},
              "lamb_ssa": {"amac_loops_lowered": 50},
              "kernels": [
                  {
                      "name": "tinylamb_diag-0",
                      "tier": "D",
                      "lamb_ssa": {"amac_loops_lowered": 50},
                  }
              ],
          }),
          encoding="utf-8",
      )
      rc_td_ro = jg.main([
          "--dump-dir",
          str(td_rollup_dir),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_td_ro, 0)
      td_su = json.loads(rep_json.read_text(encoding="utf-8"))[
          "scale_up_report"
      ]["corpora"]["default"]
      self.assertIsNone(td_su["dead_pass_counters"]["counters"]["L25"])
      self.assertEqual(td_su["dead_pass_counters"]["counters"]["E21"], 3)
      self.assertIsNone(td_su["l25_auto_amac_mbuf"]["amac_loops_lowered"])

      # Malformed kernels container / non-dict entry -> exit 2.
      for bad_name, payload in (
          ("kernels_not_list.json", {"kernels": {"tier": "A"}}),
          ("kernels_null.json", {"kernels": None}),
          ("kernels_bad_entry.json", {"kernels": ["not-a-dict"]}),
          (
              "kernels_tier_d_bad_val.json",
              {"kernels": [{"tier": "D", "lamb_ssa": {"amac_loops_lowered": "x"}}]},
          ),
      ):
        bad_path = d / bad_name
        bad_path.write_text(json.dumps(payload), encoding="utf-8")
        rc_bad = jg.main([
            "--dump-dir",
            str(d),
            "--skip-source-scan",
            "--skip-objdump",
            "--scale-up-report",
            "--stats-json",
            str(bad_path),
        ])
        self.assertEqual(rc_bad, 2, bad_name)

  def test_scale_up_cli_validation_fail_closed(self) -> None:
    clean_ir = (
        "define i64 @tinylamb_scalar_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      d1 = Path(td) / "d1"
      d2 = Path(td) / "d2"
      d1.mkdir()
      d2.mkdir()
      (d1 / "tinylamb_scalar_stage-0.ll").write_text(clean_ir, encoding="utf-8")
      (d2 / "tinylamb_scalar_stage-0.ll").write_text(clean_ir, encoding="utf-8")
      existing_json = Path(td) / "s.json"
      existing_json.write_text(
          json.dumps({"scale_up": {"L25": 1}}), encoding="utf-8"
      )
      existing_json_2 = Path(td) / "s2.json"
      existing_json_2.write_text(
          json.dumps({"scale_up": {"E21": 2}}), encoding="utf-8"
      )
      existing_log = Path(td) / "s.log"
      existing_log.write_text("E22=3\n", encoding="utf-8")
      existing_log_2 = Path(td) / "s2.log"
      existing_log_2.write_text("K16=4\n", encoding="utf-8")
      missing_json = Path(td) / "missing.json"
      missing_log = Path(td) / "missing.log"
      rep_json = Path(td) / "report.json"

      # 1. Unlabeled --stats-json with >1 --dump-dir (existing or missing).
      for sp in (existing_json, missing_json):
        self.assertEqual(
            jg.main([
                "--dump-dir",
                f"a={d1}",
                "--dump-dir",
                f"b={d2}",
                "--skip-source-scan",
                "--skip-objdump",
                "--scale-up-report",
                "--stats-json",
                str(sp),
            ]),
            2,
        )

      # 2. Unknown label --stats-json (missing or existing).
      for sp in (existing_json, missing_json):
        self.assertEqual(
            jg.main([
                "--dump-dir",
                f"a={d1}",
                "--skip-source-scan",
                "--skip-objdump",
                "--scale-up-report",
                "--stats-json",
                f"typo={sp}",
            ]),
            2,
        )

      # 3. Unknown label --stats-log (missing or existing).
      for lp in (existing_log, missing_log):
        self.assertEqual(
            jg.main([
                "--dump-dir",
                f"a={d1}",
                "--skip-source-scan",
                "--skip-objdump",
                "--scale-up-report",
                "--stats-log",
                f"typo={lp}",
            ]),
            2,
        )

      # 4. Unlabeled --stats-log with >1 --dump-dir (existing or missing).
      for lp in (existing_log, missing_log):
        self.assertEqual(
            jg.main([
                "--dump-dir",
                f"a={d1}",
                "--dump-dir",
                f"b={d2}",
                "--skip-source-scan",
                "--skip-objdump",
                "--scale-up-report",
                "--stats-log",
                str(lp),
            ]),
            2,
        )

      # 5. --stats-json / --stats-log without --scale-up-report/--strict-scale-up.
      self.assertEqual(
          jg.main([
              "--dump-dir",
              str(d1),
              "--skip-source-scan",
              "--skip-objdump",
              "--stats-json",
              str(existing_json),
          ]),
          2,
      )
      self.assertEqual(
          jg.main([
              "--dump-dir",
              str(d1),
              "--skip-source-scan",
              "--skip-objdump",
              "--stats-log",
              str(existing_log),
          ]),
          2,
      )

      # Single --dump-dir with unlabeled stats files works.
      self.assertEqual(
          jg.main([
              "--dump-dir",
              str(d1),
              "--skip-source-scan",
              "--skip-objdump",
              "--scale-up-report",
              "--stats-json",
              str(existing_json),
              "--stats-log",
              str(existing_log),
              "--json",
              str(rep_json),
          ]),
          0,
      )
      single_dp = json.loads(rep_json.read_text(encoding="utf-8"))[
          "scale_up_report"
      ]["corpora"]["default"]["dead_pass_counters"]
      self.assertEqual(single_dp["counters"]["L25"], 1)
      self.assertEqual(single_dp["counters"]["E22"], 3)

      # Multi --dump-dir with properly labeled stats files works.
      self.assertEqual(
          jg.main([
              "--dump-dir",
              f"a={d1}",
              "--dump-dir",
              f"b={d2}",
              "--skip-source-scan",
              "--skip-objdump",
              "--scale-up-report",
              "--stats-json",
              f"a={existing_json}",
              "--stats-json",
              f"b={existing_json_2}",
              "--stats-log",
              f"a={existing_log}",
              "--stats-log",
              f"b={existing_log_2}",
              "--json",
              str(rep_json),
          ]),
          0,
      )
      multi = json.loads(rep_json.read_text(encoding="utf-8"))[
          "scale_up_report"
      ]["corpora"]
      self.assertEqual(multi["a"]["dead_pass_counters"]["counters"]["L25"], 1)
      self.assertEqual(multi["a"]["dead_pass_counters"]["counters"]["E22"], 3)
      self.assertEqual(multi["b"]["dead_pass_counters"]["counters"]["E21"], 2)
      self.assertEqual(multi["b"]["dead_pass_counters"]["counters"]["K16"], 4)

  def test_scale_up_malformed_types_and_negative_log_counters(self) -> None:
    clean_ir = (
        "define i64 @tinylamb_scalar_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_scalar_stage-0.ll").write_text(clean_ir, encoding="utf-8")
      rep_json = d / "report.json"

      malformed_payloads = [
          ("root_list.json", "[1, 2, 3]"),
          ("root_str.json", '"bad"'),
          ("root_null.json", "null"),
          ("scale_up_list.json", '{"scale_up": [1, 2, 3]}'),
          ("scale_up_null.json", '{"scale_up": null}'),
          ("lamb_ssa_str.json", '{"lamb_ssa": "bad"}'),
          ("passes_int.json", '{"passes": 7}'),
          ("rule_counts_bool.json", '{"rule_counts": true}'),
          ("val_str.json", '{"scale_up": {"L25": "oops"}}'),
          ("val_true.json", '{"scale_up": {"E21": true}}'),
          ("val_false.json", '{"scale_up": {"E22": false}}'),
          ("val_null.json", '{"scale_up": {"K16": null}}'),
          ("val_nan.json", '{"scale_up": {"L25": NaN}}'),
          ("val_inf.json", '{"scale_up": {"E21": Infinity}}'),
          ("val_float.json", '{"scale_up": {"K17": 1.5}}'),
          ("val_list.json", '{"scale_up": {"L12": [1]}}'),
          ("val_dict.json", '{"scale_up": {"L25": {"a": 1}}}'),
          ("sub_bool.json", '{"lamb_ssa": {"amac_loops_lowered": true}}'),
          ("top_str.json", '{"L25": "oops"}'),
      ]
      for fname, raw in malformed_payloads:
        p = d / fname
        p.write_text(raw, encoding="utf-8")
        rc = jg.main([
            "--dump-dir",
            str(d),
            "--skip-source-scan",
            "--skip-objdump",
            "--scale-up-report",
            "--stats-json",
            str(p),
        ])
        self.assertEqual(rc, 2, f"{fname}: {raw}")

      # Non-dict JSONL line also fails closed with exit 2.
      bad_jsonl = d / "bad_line.jsonl"
      bad_jsonl.write_text('{"scale_up": {"L25": 1}}\n[1, 2]\n', encoding="utf-8")
      self.assertEqual(
          jg.main([
              "--dump-dir",
              str(d),
              "--skip-source-scan",
              "--skip-objdump",
              "--scale-up-report",
              "--stats-json",
              str(bad_jsonl),
          ]),
          2,
      )

      # Unrelated non-counter fields (including null / bool) remain valid.
      (d / "tinylamb_ht_probe_stage-1.ll").write_text(
          "define i64 @tinylamb_ht_probe_stage(ptr readonly %0) {\n"
          "entry:\n"
          "  br label %p.am.go\n"
          "p.am.go:\n"
          "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
          "  ret i64 0\n"
          "}\n",
          encoding="utf-8",
      )
      ok_meta = d / "ok_meta.json"
      ok_meta.write_text(
          json.dumps({
              "name": "x",
              "compiled": None,
              "lamb_ssa": {"enabled": True, "amac_loops_lowered": 2.0},
              "scale_up": {"E21": 1, "E22": 1, "K16": 1, "K17": 1, "L12": 1},
          }),
          encoding="utf-8",
      )
      self.assertEqual(
          jg.main([
              "--dump-dir",
              str(d),
              "--skip-source-scan",
              "--skip-objdump",
              "--strict-scale-up",
              "--stats-json",
              str(ok_meta),
          ]),
          0,
      )

      # Negative counters in --stats-log are recorded and flagged as dead.
      neg_log = d / "neg.log"
      neg_log.write_text(
          "L25=-1 E21=1 double_range_proven=0 E22=1 K16=1 "
          "monomorphic_probe_spec=-2 partition_chains=-1/4\n",
          encoding="utf-8",
      )
      rc_neg_ro = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--stats-log",
          str(neg_log),
          "--json",
          str(rep_json),
      ])
      self.assertEqual(rc_neg_ro, 0)
      neg_dp = json.loads(rep_json.read_text(encoding="utf-8"))[
          "scale_up_report"
      ]["corpora"]["default"]["dead_pass_counters"]
      self.assertEqual(
          neg_dp["counters"],
          {"L25": -1, "E21": 1, "E22": 1, "K16": 1, "K17": -2, "L12": -1},
      )
      self.assertEqual(neg_dp["dead_passes"], ["L25", "K17", "L12"])
      rc_neg_strict = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-log",
          str(neg_log),
      ])
      self.assertEqual(rc_neg_strict, 1)

  def test_k17_specialized_probe_suffixes_counted_in_ht_probe(self):
    spec_ir = """
define i64 @tinylamb_ht_probe_star_step_direct_s10(ptr readonly %0) {
  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)
  ret i64 0
}
define i64 @tinylamb_ht_probe_composite_s27048(ptr readonly %0) {
  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)
  ret i64 0
}
define i64 @tinylamb_ht_probe_composite_sZZ(ptr readonly %0) {
  ret i64 0
}
"""
    m = jg.parse_ir_module("tinylamb_ht_probe_star_step_direct_s10", spec_ir)
    self.assertEqual(m["ht_probe_fns"], 2)
    self.assertEqual(m["ht_probe_stage_fns"], 2)
    self.assertEqual(m["ht_probe_prefetch_req_fns"], 2)
    self.assertEqual(m["ht_probe_prefetch_fns"], 2)

    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_ht_probe_star_step_direct_s10-0.ll").write_text(
          "define i64 @tinylamb_ht_probe_star_step_direct_s10(ptr readonly %0) {\n"
          "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
          "  ret i64 0\n"
          "}\n",
          encoding="utf-8",
      )
      (d / "tinylamb_ht_probe_composite_s27048-1.ll").write_text(
          "define i64 @tinylamb_ht_probe_composite_s27048(ptr readonly %0) {\n"
          "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
          "  ret i64 0\n"
          "}\n",
          encoding="utf-8",
      )
      (d / "jit_stats-1.json").write_text(
          json.dumps({
              "schema": 1,
              "kernels": [
                  {
                      "name": "tinylamb_ht_probe_star_step_direct_s10-0",
                      "tag": "tinylamb_ht_probe_star_step_direct_s10",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 2,
                      "rows": 512,
                      "compile_us": {"total": 1000},
                      "lamb_ssa": {"monomorphic_probe_spec": 1},
                  },
                  {
                      "name": "tinylamb_ht_probe_composite_s27048-1",
                      "tag": "tinylamb_ht_probe_composite_s27048",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 1,
                      "rows": 256,
                      "compile_us": {"total": 2000},
                      "lamb_ssa": {"monomorphic_probe_spec": 1},
                  },
              ],
          }),
          encoding="utf-8",
      )
      out_json = d / "rep.json"
      rc = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--scale-up-report",
          "--json",
          str(out_json),
      ])
      self.assertEqual(rc, 0)
      rep = json.loads(out_json.read_text(encoding="utf-8"))
      totals = rep["corpora"]["default"]["totals"]
      self.assertEqual(totals["ht_probe_fns"], 2)
      self.assertEqual(totals["ht_probe_prefetch_fns"], 2)
      self.assertEqual(
          rep["corpora"]["default"]["jit_stats"]["ht_probe_compile_ms"][
              "count"
          ],
          2,
      )
      dp = rep["scale_up_report"]["corpora"]["default"]["dead_pass_counters"]
      self.assertEqual(dp["counters"]["K17"], 2)
      self.assertNotIn("K17", dp["dead_passes"])

  def test_p23_cross_corpus_aggregation_l25_markers_and_honest_e21_l12(
      self,
  ) -> None:
    clean_ir = (
        "define i64 @tinylamb_scalar_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
    )
    l25_ir = (
        "define i64 @tinylamb_ht_probe_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  br label %p.am.go\n"
        "p.am.go:\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  ret i64 0\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      sql_dir = root / "sql"
      jt_dir = root / "jit_test"
      cd_dir = root / "const_div"
      for p in (sql_dir, jt_dir, cd_dir):
        p.mkdir()
      (sql_dir / "tinylamb_ht_probe_stage-1.ll").write_text(
          l25_ir, encoding="utf-8"
      )
      (jt_dir / "tinylamb_scalar_stage-0.ll").write_text(
          clean_ir, encoding="utf-8"
      )
      (cd_dir / "tinylamb_scalar_stage-0.ll").write_text(
          clean_ir, encoding="utf-8"
      )

      sql_stats = root / "sql_stats.json"
      sql_stats.write_text(
          json.dumps({
              "scale_up": {
                  "L25": 2,
                  "E21": 0,
                  "unchecked_guarded": 4,
                  "E22": 1,
                  "K16": 3,
                  "K17": 1,
              }
          }),
          encoding="utf-8",
      )
      jt_stats = root / "jt_stats.json"
      jt_stats.write_text(
          json.dumps({"scale_up": {"double_range_proven": 2}}),
          encoding="utf-8",
      )
      explain_log = root / "explain.log"
      explain_log.write_text("partition_chains=3/4\n", encoding="utf-8")
      out_json = root / "multi.json"

      # Multi-corpus --strict-scale-up succeeds when rules span sql + jit_test + explain.log,
      # while narrow const_div contributes no counters and per-corpus dead_passes stay exact.
      rc_ok = jg.main([
          "--dump-dir",
          f"sql={sql_dir}",
          "--dump-dir",
          f"jit_test={jt_dir}",
          "--dump-dir",
          f"const_div={cd_dir}",
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          f"sql={sql_stats}",
          "--stats-json",
          f"jit_test={jt_stats}",
          "--stats-log",
          f"sql={explain_log}",
          "--json",
          str(out_json),
      ])
      self.assertEqual(rc_ok, 0)
      rep = json.loads(out_json.read_text(encoding="utf-8"))["scale_up_report"]
      self.assertEqual(rep["corpora"]["sql"]["dead_pass_counters"]["dead_passes"], ["E21"])
      self.assertEqual(
          rep["corpora"]["const_div"]["dead_pass_counters"]["unavailable_rules"],
          list(jg.TRACKED_SCALE_UP_RULES),
      )
      agg = rep["aggregate"]
      self.assertEqual(
          agg["counters"],
          {"L25": 2, "E21": 2, "E22": 1, "K16": 3, "K17": 1, "L12": 3},
      )
      self.assertEqual(agg["dead_passes"], [])
      self.assertEqual(agg["unavailable_rules"], [])
      self.assertEqual(
          agg["ir_l25_marker_modules"], ["sql:tinylamb_ht_probe_stage-1"]
      )
      formatted = jg.format_scale_up_report(rep)
      self.assertIn("[aggregate]", formatted)
      self.assertIn("clobbered=", formatted)

      # Cross-invocation --aggregate-scale-up works without --dump-dir, handles
      # duplicate "default" labels, accepts standalone scale_up_report JSON, and
      # folds unlabeled --stats-log (L12 via partition_chains).
      r1 = root / "r1.json"
      r2 = root / "r2.json"
      self.assertEqual(
          jg.main([
              "--dump-dir",
              str(sql_dir),
              "--skip-source-scan",
              "--skip-objdump",
              "--scale-up-report",
              "--stats-json",
              str(sql_stats),
              "--json",
              str(r1),
          ]),
          0,
      )
      self.assertEqual(
          jg.main([
              "--dump-dir",
              str(jt_dir),
              "--skip-source-scan",
              "--skip-objdump",
              "--scale-up-report",
              "--stats-json",
              str(jt_stats),
              "--json",
              str(r2),
          ]),
          0,
      )
      r2_standalone = root / "r2_standalone.json"
      r2_standalone.write_text(
          json.dumps(json.loads(r2.read_text(encoding="utf-8"))["scale_up_report"]),
          encoding="utf-8",
      )
      agg_json = root / "agg.json"
      rc_agg_ok = jg.main([
          "--aggregate-scale-up",
          str(r1),
          str(r2_standalone),
          "--stats-log",
          str(explain_log),
          "--strict-scale-up",
          "--json",
          str(agg_json),
      ])
      self.assertEqual(rc_agg_ok, 0)
      agg_rep = json.loads(agg_json.read_text(encoding="utf-8"))[
          "scale_up_report"
      ]
      self.assertEqual(len(agg_rep["corpora"]), 2)
      self.assertEqual(
          agg_rep["aggregate"]["counters"],
          {"L25": 2, "E21": 2, "E22": 1, "K16": 3, "K17": 1, "L12": 3},
      )

      # Global dead rule (L12 omitted) fails --strict-scale-up.
      rc_agg_missing_l12 = jg.main([
          "--aggregate-scale-up",
          str(r1),
          str(r2_standalone),
          "--strict-scale-up",
          "--json",
          str(agg_json),
      ])
      self.assertEqual(rc_agg_missing_l12, 1)
      self.assertTrue(
          any(
              "unavailable_rules=['L12']" in e
              for e in json.loads(agg_json.read_text(encoding="utf-8"))[
                  "failures"
              ]
          )
      )

      # Global 0 rule fails --strict-scale-up.
      zero_log = root / "zero.log"
      zero_log.write_text("partition_chains=0/4\n", encoding="utf-8")
      rc_agg_zero = jg.main([
          "--aggregate-scale-up",
          str(r1),
          str(r2_standalone),
          "--stats-log",
          str(zero_log),
          "--strict-scale-up",
          "--json",
          str(agg_json),
      ])
      self.assertEqual(rc_agg_zero, 1)
      self.assertTrue(
          any(
              "dead_passes=['L12']" in e
              for e in json.loads(agg_json.read_text(encoding="utf-8"))[
                  "failures"
              ]
          )
      )

      # Negative counter in one corpus cannot be masked by positive in another.
      neg_stats = root / "neg_l25.json"
      neg_stats.write_text(
          json.dumps({"scale_up": {"L25": -1}}), encoding="utf-8"
      )
      rc_agg_neg = jg.main([
          "--aggregate-scale-up",
          str(r1),
          str(r2_standalone),
          "--stats-json",
          str(neg_stats),
          "--stats-log",
          str(explain_log),
          "--strict-scale-up",
          "--json",
          str(agg_json),
      ])
      self.assertEqual(rc_agg_neg, 1)
      self.assertTrue(
          any(
              "negative_source_rules=['L25']" in e
              for e in json.loads(agg_json.read_text(encoding="utf-8"))[
                  "failures"
              ]
          )
      )

      # Empty ir_l25_marker_modules globally fails --strict-scale-up.
      all_stats = root / "all_stats.json"
      all_stats.write_text(
          json.dumps({
              "scale_up": {
                  "L25": 2,
                  "E21": 2,
                  "E22": 1,
                  "K16": 3,
                  "K17": 1,
                  "L12": 3,
              }
          }),
          encoding="utf-8",
      )
      rc_no_markers = jg.main([
          "--dump-dir",
          f"jit_test={jt_dir}",
          "--dump-dir",
          f"const_div={cd_dir}",
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          f"jit_test={all_stats}",
          "--json",
          str(agg_json),
      ])
      self.assertEqual(rc_no_markers, 1)
      self.assertTrue(
          any(
              "ir_l25_marker_modules is empty" in e
              for e in json.loads(agg_json.read_text(encoding="utf-8"))[
                  "failures"
              ]
          )
      )

      # unchecked_guarded MUST NOT be aliased to E21 in JSON or logs.
      ug_json = root / "ug.json"
      ug_json.write_text(
          json.dumps({"scale_up": {"L25": 1, "unchecked_guarded": 9, "E22": 1, "K16": 1, "K17": 1, "L12": 1}}),
          encoding="utf-8",
      )
      ug_log = root / "ug.log"
      ug_log.write_text("unchecked_guarded=7\n", encoding="utf-8")
      rc_ug = jg.main([
          "--dump-dir",
          str(sql_dir),
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          str(ug_json),
          "--stats-log",
          str(ug_log),
          "--json",
          str(agg_json),
      ])
      self.assertEqual(rc_ug, 1)
      ug_agg = json.loads(agg_json.read_text(encoding="utf-8"))[
          "scale_up_report"
      ]["aggregate"]
      self.assertIsNone(ug_agg["counters"]["E21"])
      self.assertEqual(ug_agg["unavailable_rules"], ["E21"])

      # Malformed/missing --aggregate-scale-up files and --gate without --dump-dir fail closed (exit 2).
      bad_rep = root / "bad_rep.json"
      bad_rep.write_text('{"corpora": {}}', encoding="utf-8")
      for bad_argv in (
          ["--aggregate-scale-up", str(root / "missing.json")],
          ["--aggregate-scale-up", str(bad_rep)],
          ["--aggregate-scale-up", str(r1), "--gate", "G5"],
      ):
        self.assertEqual(jg.main(bad_argv), 2, str(bad_argv))

      # Breakdown of dominates_latch vs conditional_in_loop vs in_cold_bb and
      # volatile loads is preserved and strict mode never silently exempts them.
      bd_dir = root / "breakdown"
      bd_dir.mkdir()
      (bd_dir / "tinylamb_ht_probe_stage-1.ll").write_text(
          "define i64 @bd_fn(ptr readonly %desc, i64 %n) {\n"
          "entry:\n"
          "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
          "  %f1 = getelementptr i8, ptr %desc, i64 16\n"
          "  br label %loop\n"
          "loop:\n"
          "  %i = phi i64 [ 0, %entry ], [ %ni, %latch ]\n"
          "  %dom = load i64, ptr %f0\n"
          "  %vol = load volatile i64, ptr %f0\n"
          "  %c0 = icmp eq i64 %i, 0\n"
          "  br i1 %c0, label %slow.bb, label %latch\n"
          "slow.bb:\n"
          "  %cold_ld = load i64, ptr %f1\n"
          "  br label %latch\n"
          "latch:\n"
          "  %ni = add i64 %i, 1\n"
          "  %c1 = icmp ult i64 %ni, %n\n"
          "  br i1 %c1, label %loop, label %exit\n"
          "exit:\n"
          "  ret i64 %dom\n"
          "}\n",
          encoding="utf-8",
      )
      rc_bd = jg.main([
          "--dump-dir",
          str(bd_dir),
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          str(all_stats),
          "--json",
          str(agg_json),
      ])
      self.assertEqual(rc_bd, 1)
      bd_data = json.loads(agg_json.read_text(encoding="utf-8"))
      bd_ud = bd_data["scale_up_report"]["corpora"]["default"][
          "unhoisted_descriptor_loads"
      ]
      self.assertEqual(bd_ud["total"], 2)
      self.assertEqual(bd_ud["non_tier_d_dominates_latch"], 1)
      self.assertEqual(bd_ud["non_tier_d_conditional_in_loop"], 1)
      self.assertEqual(bd_ud["non_tier_d_in_cold_bb"], 1)
      self.assertTrue(
          any("dom_latch=1, cond=1, cold_bb=1" in e for e in bd_data["failures"])
      )
      self.assertTrue(
          any("hot_loop_load_volatile=1" in e for e in bd_data["failures"])
      )

  def test_p24_unhoisted_descriptor_loads_calls_and_aliasing(self) -> None:
    hdr = "define i64 @f(ptr readonly %desc, ptr %other, i64 %n, ptr %fn) {"

    def _run(body: str) -> dict[str, object]:
      return jg._find_unhoisted_descriptor_loads(hdr, body)

    def _loop_body(
        extra_entry: str = "",
        extra_loop: str = "",
        load_meta: str = "",
        load_dst: str = "%dom",
        load_ptr: str = "%f0",
    ) -> str:
      return (
          "entry:\n"
          "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
          "  %f1 = getelementptr i8, ptr %desc, i64 16\n"
          f"{extra_entry}"
          "  br label %loop\n"
          "loop:\n"
          "  %i = phi i64 [ 0, %entry ], [ %ni, %latch ]\n"
          f"  {load_dst} = load i64, ptr {load_ptr}{load_meta}\n"
          f"{extra_loop}"
          "  br label %latch\n"
          "latch:\n"
          "  %ni = add i64 %i, 1\n"
          "  %c = icmp ult i64 %ni, %n\n"
          "  br i1 %c, label %loop, label %exit\n"
          "exit:\n"
          f"  ret i64 {load_dst}\n"
      )

    # 1. Mutating external calls (including param-only readonly, invoke,
    #    memory(read, write), and indirect calls) suppress false positives.
    for case_name, call_line in (
        ("plain_call", "  call void @ext_mut(ptr %f0)\n"),
        ("param_only_readonly", "  call void @ext_mut(ptr readonly %f0)\n"),
        ("mem_read_write", "  call void @ext_mut(ptr %f0) memory(read, write)\n"),
        ("indirect_call", "  %ir = call i64 %fn(ptr %f0)\n"),
        ("memcpy_intrinsic", "  call void @llvm.memcpy.p0.p0.i64(ptr %other, ptr %f0, i64 8, i1 false)\n"),
    ):
      res = _run(_loop_body(extra_loop=call_line))
      self.assertEqual(res["total"], 0, case_name)
      self.assertEqual(res["clobbered_or_aliased"], 1, case_name)
      self.assertEqual(res["clobbered_by_call"], 1, case_name)
      self.assertEqual(res["aliased_by_store"], 0, case_name)

    invoke_body = (
        "entry:\n"
        "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %ni, %ok ]\n"
        "  %dom = load i64, ptr %f0\n"
        "  %rv = invoke i64 @ext_inv(ptr %f0) to label %ok unwind label %lpad\n"
        "ok:\n"
        "  %ni = add i64 %i, 1\n"
        "  %c = icmp ult i64 %ni, %n\n"
        "  br i1 %c, label %loop, label %exit\n"
        "lpad:\n"
        "  ret i64 0\n"
        "exit:\n"
        "  ret i64 %dom\n"
    )
    inv_res = _run(invoke_body)
    self.assertEqual(inv_res["total"], 0)
    self.assertEqual(inv_res["clobbered_by_call"], 1)

    # 2. Non-clobbering calls & safe intrinsics do NOT suppress genuine loads.
    for case_name, call_line in (
        ("readonly", "  call void @ro_fn(ptr %f0) readonly\n"),
        ("readnone", "  call void @rn_fn(ptr %f0) readnone\n"),
        ("memory_none", "  call void @mn_fn(ptr %f0) memory(none)\n"),
        ("memory_read", "  call void @mr_fn(ptr %f0) memory(read)\n"),
        (
            "memory_argmem_read",
            "  call void @ma_fn(ptr %f0) memory(argmem: read, inaccessiblemem: none)\n",
        ),
        ("prefetch", "  call void @llvm.prefetch.p0(ptr %f0, i32 0, i32 1, i32 1)\n"),
        ("lifetime_start", "  call void @llvm.lifetime.start.p0(i64 8, ptr %other)\n"),
        ("lifetime_end", "  call void @llvm.lifetime.end.p0(i64 8, ptr %other)\n"),
        ("assume", "  call void @llvm.assume(i1 true)\n"),
        ("dbg_value", "  call void @llvm.dbg.value(metadata i64 %dom)\n"),
        (
            "noalias_scope_decl",
            "  call void @llvm.experimental.noalias.scope.decl(metadata !1)\n",
        ),
    ):
      res = _run(_loop_body(extra_loop=call_line))
      self.assertEqual(res["total"], 1, case_name)
      self.assertEqual(res["dominates_latch"], 1, case_name)
      self.assertEqual(res["clobbered_or_aliased"], 0, case_name)

    # 3. SSA name %call is NOT mistaken for a call instruction.
    call_name_res = _run(_loop_body(load_dst="%call"))
    self.assertEqual(call_name_res["total"], 1)
    self.assertEqual(call_name_res["dominates_latch"], 1)

    # 4. !invariant.load stays immune to mutating call and store aliasing.
    inv_md_res = _run(
        _loop_body(
            extra_loop=(
                "  call void @ext_mut(ptr %f0)\n"
                "  store i64 %i, ptr %f1\n"
            ),
            load_meta=", !invariant.load !0",
        )
    )
    self.assertEqual(inv_md_res["total"], 1)
    self.assertEqual(inv_md_res["dominates_latch"], 1)
    self.assertEqual(inv_md_res["clobbered_or_aliased"], 0)

    # 5. Store aliasing through variable-index GEP + load_src indirection:
    #    direct 0-hop load from %f0 stays flagged; indirect load through a
    #    pointer reloaded from %f1 is marked aliased_by_store.
    direct_ok_res = _run(
        _loop_body(
            extra_entry="  %arr = load ptr, ptr %f1\n",
            extra_loop=(
                "  %ep = getelementptr i64, ptr %arr, i64 %i\n"
                "  store i64 %i, ptr %ep\n"
            ),
        )
    )
    self.assertEqual(direct_ok_res["total"], 1)
    self.assertEqual(direct_ok_res["dominates_latch"], 1)
    self.assertEqual(direct_ok_res["aliased_by_store"], 0)

    indirect_var_gep_res = _run(
        "entry:\n"
        "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
        "  %f1 = getelementptr i8, ptr %desc, i64 16\n"
        "  %arr = load ptr, ptr %f1\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %ni, %latch ]\n"
        "  %dom = load i64, ptr %f0\n"
        "  %arr2 = load ptr, ptr %f1\n"
        "  %ind = load i64, ptr %arr2\n"
        "  %ep = getelementptr i64, ptr %arr, i64 %i\n"
        "  store i64 %i, ptr %ep\n"
        "  br label %latch\n"
        "latch:\n"
        "  %ni = add i64 %i, 1\n"
        "  %c = icmp ult i64 %ni, %n\n"
        "  br i1 %c, label %loop, label %exit\n"
        "exit:\n"
        "  ret i64 %ind\n"
    )
    self.assertEqual(indirect_var_gep_res["total"], 2)
    self.assertEqual(indirect_var_gep_res["dominates_latch"], 2)
    self.assertEqual(indirect_var_gep_res["aliased_by_store"], 1)

    # 6. Volatile load indirection stored through aliases indirect load from
    #    the same slot (%f1) without suppressing direct 0-hop load from %f0.
    vol_src_res = _run(
        "entry:\n"
        "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
        "  %f1 = getelementptr i8, ptr %desc, i64 16\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %ni, %latch ]\n"
        "  %dom = load i64, ptr %f0\n"
        "  %p1 = load ptr, ptr %f1\n"
        "  %ind = load i64, ptr %p1\n"
        "  %vp = load volatile ptr, ptr %f1\n"
        "  store i64 %i, ptr %vp\n"
        "  br label %latch\n"
        "latch:\n"
        "  %ni = add i64 %i, 1\n"
        "  %c = icmp ult i64 %ni, %n\n"
        "  br i1 %c, label %loop, label %exit\n"
        "exit:\n"
        "  ret i64 %dom\n"
    )
    self.assertEqual(vol_src_res["total"], 2)
    self.assertEqual(vol_src_res["aliased_by_store"], 1)

    # 7. Cycle-safe phi merge store aliasing.
    phi_cycle_body = (
        "entry:\n"
        "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
        "  %f1 = getelementptr i8, ptr %desc, i64 16\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %ni, %latch ]\n"
        "  %cur = phi ptr [ %f1, %entry ], [ %next, %latch ]\n"
        "  %dom = load i64, ptr %f0\n"
        "  store i64 %i, ptr %cur\n"
        "  %next = getelementptr i8, ptr %cur, i64 8\n"
        "  br label %latch\n"
        "latch:\n"
        "  %ni = add i64 %i, 1\n"
        "  %c = icmp ult i64 %ni, %n\n"
        "  br i1 %c, label %loop, label %exit\n"
        "exit:\n"
        "  ret i64 %dom\n"
    )
    phi_res = _run(phi_cycle_body)
    self.assertEqual(phi_res["total"], 0)
    self.assertEqual(phi_res["aliased_by_store"], 1)

    # 8. select merge store aliasing.
    select_res = _run(
        _loop_body(
            extra_loop=(
                "  %sc = icmp eq i64 %i, 0\n"
                "  %mp = select i1 %sc, ptr %f1, ptr %other\n"
                "  store i64 %i, ptr %mp\n"
            ),
        )
    )
    self.assertEqual(select_res["total"], 0)
    self.assertEqual(select_res["aliased_by_store"], 1)

    # 9. bitcast / addrspacecast store aliasing & cast-chained readonly load.
    cast_store_res = _run(
        _loop_body(
            extra_loop=(
                "  %bc = bitcast ptr %f1 to ptr\n"
                "  %asc = addrspacecast ptr %bc to ptr\n"
                "  store i64 %i, ptr %asc\n"
            ),
        )
    )
    self.assertEqual(cast_store_res["total"], 0)
    self.assertEqual(cast_store_res["aliased_by_store"], 1)

    cast_load_res = _run(
        _loop_body(
            extra_entry="  %f0_bc = bitcast ptr %f0 to ptr\n",
            load_ptr="%f0_bc",
        )
    )
    self.assertEqual(cast_load_res["total"], 1)
    self.assertEqual(cast_load_res["dominates_latch"], 1)

    # 10. Disjoint variable-index store to %other keeps genuine load flagged.
    disjoint_res = _run(
        _loop_body(
            extra_loop=(
                "  %ep = getelementptr i64, ptr %other, i64 %i\n"
                "  store i64 %i, ptr %ep\n"
            ),
        )
    )
    self.assertEqual(disjoint_res["total"], 1)
    self.assertEqual(disjoint_res["dominates_latch"], 1)
    self.assertEqual(disjoint_res["clobbered_or_aliased"], 0)

    # 11. Prefix/suffix spoofing in call/invoke MUST stay clobbering.
    for case_name, call_line in (
        ("lhs_readonly_ssa", "  %readonly = call i64 @ext_mut(ptr %f0)\n"),
        ("callee_dot_readonly", "  call void @ext.readonly(ptr %f0)\n"),
        ("quoted_attr_readonly", '  call void @ext_mut(ptr %f0) "k"="readonly"\n'),
        (
            "operand_bundle_readonly",
            '  call void @ext_mut(ptr %f0) [ "deopt"(ptr readonly %f0) ]\n',
        ),
        ("unknown_attr_group", "  call void @ext_mut(ptr %f0) #9\n"),
    ):
      res = _run(_loop_body(extra_loop=call_line))
      self.assertEqual(res["total"], 0, case_name)
      self.assertEqual(res["clobbered_by_call"], 1, case_name)

    invoke_label_spoof = (
        "entry:\n"
        "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %ni, %bb.readonly ]\n"
        "  %dom = load i64, ptr %f0\n"
        "  invoke void @ext_mut(ptr %f0) to label %bb.readonly unwind label %lpad\n"
        "bb.readonly:\n"
        "  %ni = add i64 %i, 1\n"
        "  %c = icmp ult i64 %ni, %n\n"
        "  br i1 %c, label %loop, label %exit\n"
        "lpad:\n"
        "  ret i64 0\n"
        "exit:\n"
        "  ret i64 %dom\n"
    )
    inv_spoof_res = _run(invoke_label_spoof)
    self.assertEqual(inv_spoof_res["total"], 0)
    self.assertEqual(inv_spoof_res["clobbered_by_call"], 1)

    # 12. Module-level declare/#N memory(none) (real LLVM 23 intrinsics like
    #     @llvm.fabs.f64) are recognized as non-clobbering; mutating #N stays
    #     clobbering.
    mod_ir = (
        "declare double @llvm.fabs.f64(double) #1\n"
        "declare void @mut_helper(ptr) #2\n"
        "attributes #1 = { nocallback nofree nosync nounwind willreturn memory(none) }\n"
        'attributes #2 = { nounwind "k"="readonly" }\n'
    )
    non_clob_callees, non_clob_groups = jg._parse_module_fn_attrs(mod_ir)
    self.assertIn("@llvm.fabs.f64", non_clob_callees)
    self.assertNotIn("@mut_helper", non_clob_callees)
    self.assertIn("#1", non_clob_groups)
    self.assertNotIn("#2", non_clob_groups)
    fabs_res = jg._find_unhoisted_descriptor_loads(
        hdr,
        _loop_body(extra_loop="  %a = call double @llvm.fabs.f64(double 1.0)\n"),
        non_clobbering_callees=non_clob_callees,
        non_clobbering_attr_groups=non_clob_groups,
    )
    self.assertEqual(fabs_res["total"], 1)
    self.assertEqual(fabs_res["clobbered_by_call"], 0)
    mut_attr_res = jg._find_unhoisted_descriptor_loads(
        hdr,
        _loop_body(extra_loop="  call void @mut_helper(ptr %f0) #2\n"),
        non_clobbering_callees=non_clob_callees,
        non_clobbering_attr_groups=non_clob_groups,
    )
    self.assertEqual(mut_attr_res["total"], 0)
    self.assertEqual(mut_attr_res["clobbered_by_call"], 1)

    # 13. noalias readonly param: direct 0-hop load is immune to cold mutating
    #     call, while indirect 1-hop load through loaded pointer IS clobbered.
    noalias_hdr = (
        "define i64 @f(ptr noalias readonly %desc, ptr %other, i64 %n) {"
    )
    noalias_body = (
        "entry:\n"
        "  %f0 = getelementptr i8, ptr %desc, i64 8\n"
        "  %f1 = getelementptr i8, ptr %desc, i64 16\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %ni, %latch ]\n"
        "  %dom = load i64, ptr %f0\n"
        "  %ptr1 = load ptr, ptr %f1\n"
        "  %ind = load i64, ptr %ptr1\n"
        "  %cond = icmp eq i64 %i, 0\n"
        "  br i1 %cond, label %slow, label %latch\n"
        "slow:\n"
        "  call void @cold_helper()\n"
        "  br label %latch\n"
        "latch:\n"
        "  %ni = add i64 %i, 1\n"
        "  %c = icmp ult i64 %ni, %n\n"
        "  br i1 %c, label %loop, label %exit\n"
        "exit:\n"
        "  ret i64 %dom\n"
    )
    noalias_res = jg._find_unhoisted_descriptor_loads(noalias_hdr, noalias_body)
    self.assertEqual(noalias_res["total"], 2)
    self.assertEqual(noalias_res["dominates_latch"], 2)
    self.assertEqual(noalias_res["clobbered_by_call"], 1)

  def test_p23_duplicate_aggregate_negative_intra_corpus_and_edge_cases(
      self,
  ) -> None:
    clean_ir = (
        "define i64 @tinylamb_ht_probe_stage(ptr readonly %0) {\n"
        "entry:\n"
        "  br label %p.am.go\n"
        "p.am.go:\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        "  ret i64 0\n"
        "}\n"
    )
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      d = root / "d"
      d.mkdir()
      (d / "tinylamb_ht_probe_stage-1.ll").write_text(
          clean_ir, encoding="utf-8"
      )
      s_neg = root / "s_neg.json"
      s_pos = root / "s_pos.json"
      s_neg.write_text(json.dumps({"scale_up": {"L25": -1}}), encoding="utf-8")
      s_pos.write_text(
          json.dumps({
              "scale_up": {
                  "L25": 5,
                  "E21": 1,
                  "E22": 1,
                  "K16": 1,
                  "K17": 1,
                  "L12": 1,
              }
          }),
          encoding="utf-8",
      )
      rep = root / "rep.json"
      # Intra-corpus -1 + +5 must still fail strict mode via negative_source_rules.
      rc_neg = jg.main([
          "--dump-dir",
          str(d),
          "--skip-source-scan",
          "--skip-objdump",
          "--strict-scale-up",
          "--stats-json",
          str(s_neg),
          "--stats-json",
          str(s_pos),
          "--json",
          str(rep),
      ])
      self.assertEqual(rc_neg, 1)
      neg_data = json.loads(rep.read_text(encoding="utf-8"))
      self.assertEqual(
          neg_data["scale_up_report"]["aggregate"]["counters"]["L25"], 4
      )
      self.assertTrue(
          any(
              "negative_source_rules=['L25']" in e
              for e in neg_data["failures"]
          )
      )

      # Duplicate --aggregate-scale-up path fails closed with exit 2.
      self.assertEqual(
          jg.main(["--aggregate-scale-up", str(rep), str(rep)]), 2
      )

      # Missing --explain-log with --aggregate-scale-up fails closed with exit 2.
      self.assertEqual(
          jg.main([
              "--aggregate-scale-up",
              str(rep),
              "--explain-log",
              str(root / "missing.log"),
          ]),
          2,
      )

      # Whitespace-only ir_l25_marker_modules entry fails closed with exit 2.
      ws_rep = json.loads(rep.read_text(encoding="utf-8"))
      ws_rep["scale_up_report"]["corpora"]["default"]["l25_auto_amac_mbuf"][
          "ir_l25_marker_modules"
      ] = ["   "]
      ws_path = root / "ws.json"
      ws_path.write_text(json.dumps(ws_rep), encoding="utf-8")
      self.assertEqual(jg.main(["--aggregate-scale-up", str(ws_path)]), 2)

  def test_wave_s1_structural_telemetry_report_only_and_aggregate(self) -> None:
    gp_label_ir = (
        "define i64 @tinylamb_ht_probe_u128(ptr readonly %0) {\n"
        "entry:\n"
        "  br label %p.gp.s1\n"
        "p.gp.s1:\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1) #3\n"
        "  br label %p.gp.s2\n"
        "p.gp.s2:\n"
        "  ret i64 0\n"
        "}\n"
        "attributes #3 = { nocallback nofree nosync nounwind willreturn }\n"
    )
    gp_md_ir = (
        "define i64 @tinylamb_ht_probe_pairs(ptr readonly %0) {\n"
        "entry:\n"
        "  br label %loop\n"
        "loop:\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1) #1\n"
        "  br i1 false, label %loop, label %exit, !llvm.loop !7\n"
        "exit:\n"
        "  ret i64 0\n"
        "}\n"
        "!7 = distinct !{!7, !8}\n"
        '!8 = !{!"tinylamb.l29.gp"}\n'
    )
    fake_gp_ir = (
        "define i64 @tinylamb_ht_probe_direct(ptr readonly %0) {\n"
        "entry:\n"
        "  ; p.gp.s1:\n"
        "  ; call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1)\n"
        '  ; !"tinylamb.l29.gp"\n'
        "  ret i64 0\n"
        "}\n"
        "declare void @llvm.prefetch.p0(ptr, i32, i32, i32)\n"
    )
    # Non-ht_probe module using GP must not push pct_of_ht_kernels over 100%.
    gp_agg_ir = (
        "define i64 @tinylamb_group_agg(ptr readonly %0) {\n"
        "entry:\n"
        "  br label %g.gp.pf\n"
        "g.gp.pf:\n"
        "  call void @llvm.prefetch.p0(ptr %0, i32 0, i32 1, i32 1) #2\n"
        "  ret i64 0\n"
        "}\n"
    )
    # LLVM 23 `#N` attribute group on readonly non-clobbering call must not
    # suppress unhoisted descriptor load detection.
    llvm23_attr_ir = (
        "define i64 @tinylamb_ht_probe_flat(ptr readonly %d) {\n"
        "entry:\n"
        "  br label %loop\n"
        "loop:\n"
        "  %i = phi i64 [ 0, %entry ], [ %next, %loop ]\n"
        "  %p = getelementptr inbounds i8, ptr %d, i64 16\n"
        "  %v = load i64, ptr %p\n"
        "  %r = call i64 @helper(i64 %v) #5\n"
        "  %next = add i64 %i, 1\n"
        "  %c = icmp ult i64 %next, %r\n"
        "  br i1 %c, label %loop, label %exit\n"
        "exit:\n"
        "  ret i64 %i\n"
        "}\n"
        "declare i64 @helper(i64)\n"
        "attributes #5 = { memory(read) }\n"
    )
    explain_log = "\n".join([
        # Exact new format with jit_kernel_stages -> 5 heavy interpreted stages.
        "Pipeline: stages=7 dop=4 llvm_stages=0 interpreted_stages=7 "
        "jit_kernel_stages=2 lamb_group_jit_batches=10 obs_rows=50000",
        # Fully JIT-covered heavy pipeline -> 0.
        "Pipeline: stages=4 dop=4 llvm_stages=0 interpreted_stages=4 "
        "jit_kernel_stages=4 lamb_select_jit_batches=8 stage_io[0]{ rows=12000 }",
        # Light query (< 10K rows) -> ignored.
        "Pipeline: stages=7 dop=1 llvm_stages=0 interpreted_stages=7 "
        "jit_kernel_stages=0 obs_rows=500",
        # Legacy q7/q13 style (no jit_kernel_stages, all JIT batches 0) -> 7.
        "Pipeline: stages=7 dop=1 llvm_stages=0 interpreted_stages=7 "
        "lamb_select_jit_batches=0 lamb_group_jit_batches=0 "
        "ht_probe_cpp_fallback_rows=15000",
        # Legacy q59 style (no jit_kernel_stages, JIT batches > 0) -> ambiguous.
        "Pipeline: stages=10 dop=4 llvm_stages=0 interpreted_stages=10 "
        "lamb_agg_batches=1064 lamb_group_jit_batches=152 obs_rows=40000",
    ]) + "\n"

    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      d1 = root / "c1"
      d2 = root / "c2"
      d1.mkdir()
      d2.mkdir()
      (d1 / "tinylamb_ht_probe_u128-0.ll").write_text(
          gp_label_ir, encoding="utf-8"
      )
      (d1 / "tinylamb_ht_probe_pairs-1.ll").write_text(
          gp_md_ir, encoding="utf-8"
      )
      (d1 / "tinylamb_ht_probe_direct-2.ll").write_text(
          fake_gp_ir, encoding="utf-8"
      )
      (d1 / "tinylamb_group_agg-3.ll").write_text(gp_agg_ir, encoding="utf-8")
      (d1 / "tinylamb_ht_probe_flat-4.ll").write_text(
          llvm23_attr_ir, encoding="utf-8"
      )
      stats1 = d1 / "jit_stats-1.json"
      stats1.write_text(
          json.dumps({
              "kernels": [
                  {
                      "name": "tinylamb_group_agg-3",
                      "tag": "tinylamb_group_agg",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 100,
                      "rows": 5100,
                  },
                  {
                      "name": "tinylamb_ht_probe_u128-0",
                      "tag": "tinylamb_ht_probe_u128",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 20,
                      "rows": 1780,
                  },
                  # Legacy kernel without "rows" must not dilute denominator.
                  {
                      "name": "tinylamb_ht_probe_pairs-1",
                      "tag": "tinylamb_ht_probe_pairs",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 50,
                  },
                  # Tier D must be excluded from avg_rows_per_jit_call.
                  {
                      "name": "tinylamb_group_agg-9",
                      "tag": "tinylamb_group_agg",
                      "tier": "D",
                      "compiled": 1,
                      "executed": 999,
                      "rows": 999,
                  },
              ],
              "scale_up": {
                  "L25": 1,
                  "E21": 1,
                  "E22": 1,
                  "K16": 1,
                  "K17": 1,
                  "L12": 1,
              },
          }),
          encoding="utf-8",
      )
      ex_log = root / "explain.log"
      ex_log.write_text(explain_log, encoding="utf-8")

      c1 = jg.analyze_dump_dir("sql", d1, objdump_bin=None, explain_paths=[ex_log])
      su1, strict_fails = jg.build_scale_up_report(
          {"sql": c1},
          stats_paths_by_label={"sql": []},
          log_paths_by_label={"sql": []},
          strict=True,
      )
      s1 = su1["corpora"]["sql"]
      self.assertEqual(s1["gp_active_modules"]["active_ht_count"], 2)
      self.assertEqual(s1["gp_active_modules"]["ht_kernel_count"], 4)
      self.assertEqual(s1["gp_active_modules"]["active_count"], 3)
      self.assertEqual(s1["gp_active_modules"]["pct_of_ht_kernels"], 50.0)
      self.assertEqual(
          s1["avg_rows_per_jit_call"]["group_agg"],
          {"rows": 5100, "calls": 100, "avg": 51.0},
      )
      self.assertEqual(
          s1["avg_rows_per_jit_call"]["ht_probe"],
          {"rows": 1780, "calls": 20, "avg": 89.0},
      )
      self.assertEqual(
          s1["avg_rows_per_jit_call"]["overall"],
          {"rows": 6880, "calls": 120, "avg": 57.33},
      )
      self.assertEqual(s1["interpreted_heavy_stages"]["status"], "available")
      self.assertEqual(s1["interpreted_heavy_stages"]["count"], 12)
      self.assertEqual(s1["interpreted_heavy_stages"]["heavy_pipelines"], 4)
      self.assertEqual(s1["interpreted_heavy_stages"]["ambiguous_pipelines"], 1)
      # LLVM 23 `#5 = { memory(read) }` must NOT clobber the loop load.
      self.assertEqual(
          s1["unhoisted_descriptor_loads"]["non_tier_d_total"], 1
      )
      self.assertEqual(
          s1["unhoisted_descriptor_loads"]["non_tier_d_clobbered_by_call"], 0
      )
      # Wave S2-S4 metrics must NOT trigger --strict-scale-up failures yet.
      self.assertFalse(
          any(
              tok in e
              for e in strict_fails
              for tok in (
                  "simd_rows_pct",
                  "avg_rows_per_jit_call",
                  "gp_active_modules",
                  "interpreted_heavy_stages",
              )
          )
      )

      # Cross-corpus aggregation round-trips through saved JSON.
      (d2 / "tinylamb_ht_probe_u128-0.ll").write_text(
          gp_label_ir, encoding="utf-8"
      )
      stats2 = d2 / "jit_stats-2.json"
      stats2.write_text(
          json.dumps({
              "kernels": [
                  {
                      "name": "tinylamb_group_agg-0",
                      "tag": "tinylamb_group_agg",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 10,
                      "rows": 10000,
                  }
              ]
          }),
          encoding="utf-8",
      )
      c2 = jg.analyze_dump_dir("tpcds", d2, objdump_bin=None)
      su2, _ = jg.build_scale_up_report(
          {"tpcds": c2},
          stats_paths_by_label={"tpcds": []},
          log_paths_by_label={"tpcds": []},
      )
      self.assertEqual(
          su2["corpora"]["tpcds"]["interpreted_heavy_stages"]["status"],
          "unavailable",
      )
      self.assertIsNone(
          su2["corpora"]["tpcds"]["interpreted_heavy_stages"]["count"]
      )
      r1 = root / "r1.json"
      r2 = root / "r2.json"
      r1.write_text(json.dumps({"scale_up_report": su1}), encoding="utf-8")
      r2.write_text(json.dumps(su2), encoding="utf-8")
      loaded = {}
      loaded.update(jg._load_scale_up_report_file(r1))
      loaded.update(jg._load_scale_up_report_file(r2))
      agg = jg._aggregate_scale_up_corpora(loaded)
      self.assertEqual(agg["gp_active_modules"]["active_ht_count"], 3)
      self.assertEqual(agg["gp_active_modules"]["ht_kernel_count"], 5)
      self.assertEqual(agg["gp_active_modules"]["pct_of_ht_kernels"], 60.0)
      self.assertEqual(
          agg["avg_rows_per_jit_call"]["group_agg"],
          {"rows": 15100, "calls": 110, "avg": 137.27},
      )
      self.assertEqual(agg["interpreted_heavy_stages"]["status"], "available")
      self.assertEqual(agg["interpreted_heavy_stages"]["count"], 12)
      text = jg.format_scale_up_report(
          {"mode": "report-only", "corpora": loaded, "aggregate": agg}
      )
      self.assertIn("s1_telemetry: simd_rows_pct=", text)
      self.assertIn("gp_active_modules=3/5(60.0%)", text)
      self.assertIn("interpreted_heavy_stages=12(ambig=1)", text)

      # Invalid avg_rows_per_jit_call.avg fails closed with ValueError.
      bad_rep = json.loads(r2.read_text(encoding="utf-8"))
      bad_rep["corpora"]["tpcds"]["avg_rows_per_jit_call"]["group_agg"][
          "avg"
      ] = -1.0
      bad_path = root / "bad.json"
      bad_path.write_text(json.dumps(bad_rep), encoding="utf-8")
      with self.assertRaises(ValueError):
        jg._load_scale_up_report_file(bad_path)

  def test_group_agg_allows_single_cold_preserve_most_helper_only(self) -> None:
    def _write_and_eval(ir_text: str, stem: str = "tinylamb_group_agg-0"):
      with tempfile.TemporaryDirectory() as td:
        d = Path(td)
        (d / f"{stem}.ll").write_text(ir_text, encoding="utf-8")
        c = jg.analyze_dump_dir("sql", d, objdump_bin=None)
        fails, _ = jg.evaluate_gate(
            "G5",
            {"sql": c},
            {"total": 0, "unjustified": 0},
            allow_missing_stats=True,
        )
        return c, fails

    # 1. Valid: 1 main kernel + 1 `internal preserve_mostcc` cold noinline helper via `#N`.
    ok_ir = (
        "define i64 @tinylamb_group_agg(ptr %d) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
        "define internal preserve_mostcc i1 @fg.miss.slow(ptr %d) #3 {\n"
        "entry:\n"
        "  ret i1 false\n"
        "}\n"
        "attributes #3 = { cold noinline nounwind }\n"
    )
    c_ok, f_ok = _write_and_eval(ok_ir)
    self.assertEqual(c_ok["max_fns_per_module_by_kind"]["group_agg"], 1)
    self.assertFalse(any("group_agg max_fns/mod" in e for e in f_ok))

    # 2. Rejected: 2nd cold preserve_mostcc helper (3 total fns -> counted=2 > 1).
    two_helpers_ir = ok_ir + (
        "define internal preserve_mostcc i1 @fg.oow.slow(ptr %d) cold noinline {\n"
        "entry:\n"
        "  ret i1 false\n"
        "}\n"
    )
    c_two, f_two = _write_and_eval(two_helpers_ir)
    self.assertEqual(c_two["max_fns_per_module_by_kind"]["group_agg"], 2)
    self.assertTrue(any("group_agg max_fns/mod=2 > 1" in e for e in f_two))

    # 3. Rejected: missing `noinline`, non-`internal`, or quoted attr spoof.
    no_noinline_ir = ok_ir.replace("cold noinline nounwind", "cold nounwind")
    _, f_nni = _write_and_eval(no_noinline_ir)
    self.assertTrue(any("group_agg max_fns/mod=2 > 1" in e for e in f_nni))

    quoted_spoof_ir = ok_ir.replace(
        "cold noinline nounwind", '"target-features"="cold noinline"'
    )
    _, f_qs = _write_and_eval(quoted_spoof_ir)
    self.assertTrue(any("group_agg max_fns/mod=2 > 1" in e for e in f_qs))

    exported_ir = ok_ir.replace("define internal preserve_mostcc", "define preserve_mostcc")
    _, f_exp = _write_and_eval(exported_ir)
    self.assertTrue(any("group_agg max_fns/mod=2 > 1" in e for e in f_exp))

    # 4. Unlisted kind (`reduce`) still fails closed.
    red_ir = ok_ir.replace("@tinylamb_group_agg", "@tinylamb_reduce_stage")
    _, f_red = _write_and_eval(red_ir, stem="tinylamb_reduce_stage-0")
    self.assertTrue(any("reduce max_fns/mod=2 > 1" in e for e in f_red))

    # 5. Param/fn name containing `preserve_mostcc` must not spoof prefix check.
    name_spoof_ir = (
        "define i64 @tinylamb_group_agg(ptr %d) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
        "define internal i1 @preserve_mostcc(ptr %preserve_mostcc) cold noinline {\n"
        "entry:\n"
        "  ret i1 false\n"
        "}\n"
    )
    _, f_ns = _write_and_eval(name_spoof_ir)
    self.assertTrue(any("group_agg max_fns/mod=2 > 1" in e for e in f_ns))

  def test_ht_probe_allows_single_cold_preserve_most_helper_and_call(self) -> None:
    def _eval(ir_text: str, stem: str = "tinylamb_ht_probe_u128-0"):
      with tempfile.TemporaryDirectory() as td:
        d = Path(td)
        (d / f"{stem}.ll").write_text(ir_text, encoding="utf-8")
        c = jg.analyze_dump_dir("sql", d, objdump_bin=None)
        fails, _ = jg.evaluate_gate(
            "G5",
            {"sql": c},
            {"total": 0, "unjustified": 0},
            allow_missing_stats=True,
        )
        return c, fails

    ok_ir = (
        "define i64 @tinylamb_ht_probe_u128(ptr %d) {\n"
        "entry:\n"
        "  call void @llvm.prefetch.p0(ptr %d, i32 0, i32 1, i32 1) #1\n"
        "  %r = call preserve_mostcc i1 @htc.cont_slow(ptr %d) #3\n"
        "  ret i64 0\n"
        "}\n"
        "define internal preserve_mostcc i1 @htc.cont_slow(ptr %d) #3 {\n"
        "entry:\n"
        "  ret i1 false\n"
        "}\n"
        "attributes #1 = { nocallback nofree nosync nounwind willreturn }\n"
        "attributes #3 = { cold noinline nounwind }\n"
    )
    c_ok, f_ok = _eval(ok_ir)
    self.assertEqual(c_ok["max_fns_per_module_by_kind"]["ht_probe"], 1)
    self.assertEqual(c_ok["totals"]["ht_probe_helper_calls"], 0)
    self.assertFalse(any("ht_probe max_fns/mod" in e for e in f_ok))
    self.assertFalse(any("ht_probe helper calls" in e for e in f_ok))

    # `ht_build_flat16` classifies under `ht_probe` and shares the same rule.
    build_ir = ok_ir.replace("@tinylamb_ht_probe_u128", "@tinylamb_ht_build_flat16")
    c_b, f_b = _eval(build_ir, stem="tinylamb_ht_build_flat16-0")
    self.assertEqual(c_b["max_fns_per_module_by_kind"]["ht_probe"], 1)
    self.assertEqual(c_b["totals"]["ht_probe_helper_calls"], 0)
    self.assertFalse(any("ht_probe helper calls" in e for e in f_b))

    # Call-site missing `preserve_mostcc` fails closed.
    cc_mismatch = ok_ir.replace(
        "call preserve_mostcc i1 @htc.cont_slow", "call i1 @htc.cont_slow"
    )
    c_cc, f_cc = _eval(cc_mismatch)
    self.assertEqual(c_cc["totals"]["ht_probe_helper_calls"], 1)
    self.assertTrue(any("ht_probe helper calls=1" in e for e in f_cc))

    # Warm helper (missing `cold noinline`) fails both max_fns and helper calls.
    warm_ir = ok_ir.replace("cold noinline nounwind", "nounwind")
    c_w, f_w = _eval(warm_ir)
    self.assertEqual(c_w["max_fns_per_module_by_kind"]["ht_probe"], 2)
    self.assertEqual(c_w["totals"]["ht_probe_helper_calls"], 1)
    self.assertTrue(any("ht_probe max_fns/mod=2 > 1" in e for e in f_w))
    self.assertTrue(any("ht_probe helper calls=1" in e for e in f_w))

    # External declaration (even with preserve_mostcc + cold + noinline) fails closed.
    ext_ir = (
        "define i64 @tinylamb_ht_probe_u128(ptr %d) {\n"
        "entry:\n"
        "  call void @llvm.prefetch.p0(ptr %d, i32 0, i32 1, i32 1)\n"
        "  %r = call preserve_mostcc i1 @ext.slow(ptr %d) #3\n"
        "  ret i64 0\n"
        "}\n"
        "declare preserve_mostcc i1 @ext.slow(ptr %d) #3\n"
        "attributes #3 = { cold noinline nounwind }\n"
    )
    c_ext, f_ext = _eval(ext_ir)
    self.assertEqual(c_ext["totals"]["ht_probe_helper_calls"], 1)
    self.assertTrue(any("ht_probe helper calls=1" in e for e in f_ext))

    # 2nd cold helper fails `ht_probe max_fns/mod=2 > 1`.
    two_ir = ok_ir + (
        "define internal preserve_mostcc i1 @htc.ovf_slow(ptr %d) cold noinline {\n"
        "entry:\n"
        "  ret i1 false\n"
        "}\n"
    )
    c_two, f_two = _eval(two_ir)
    self.assertEqual(c_two["max_fns_per_module_by_kind"]["ht_probe"], 2)
    self.assertTrue(any("ht_probe max_fns/mod=2 > 1" in e for e in f_two))

    # Spoof: external symbol in tail call + `preserve_mostcc` name.
    spoof_ir = (
        "define i64 @tinylamb_ht_probe_u128(ptr %d) {\n"
        "entry:\n"
        "  call void @llvm.prefetch.p0(ptr %d, i32 0, i32 1, i32 1)\n"
        "  %r = call preserve_mostcc i1 @htc.cont_slow(ptr %d)\n"
        "  ret i64 0\n"
        "}\n"
        "define internal i1 @htc.cont_slow(ptr %preserve_mostcc) cold noinline {\n"
        "entry:\n"
        "  ret i1 false\n"
        "}\n"
    )
    c_sp, f_sp = _eval(spoof_ir)
    self.assertEqual(c_sp["totals"]["ht_probe_helper_calls"], 1)
    self.assertTrue(any("ht_probe helper calls=1" in e for e in f_sp))

  def test_ht_probe_u128_specialized_variants_and_l29_gp_labels(self) -> None:
    u128_spec_ir = (
        "define i64 @tinylamb_ht_probe_u128_s4(ptr %d) {\n"
        "entry:\n"
        "  br label %p.gp.grp\n"
        "p.gp.grp:\n"
        "  br label %p.gp.walk\n"
        "p.gp.walk:\n"
        "  call void @llvm.prefetch.p0(ptr %d, i32 0, i32 1, i32 1) #1\n"
        "  br label %p.gp.hop\n"
        "p.gp.hop:\n"
        "  br label %p.gp.ret\n"
        "p.gp.ret:\n"
        "  ret i64 0\n"
        "}\n"
        "attributes #1 = { nocallback nofree nosync nounwind willreturn }\n"
    )
    with tempfile.TemporaryDirectory() as td:
      d = Path(td)
      (d / "tinylamb_ht_probe_u128_s4-0.ll").write_text(
          u128_spec_ir, encoding="utf-8"
      )
      (d / "tinylamb_ht_probe_u128_s0-1.ll").write_text(
          "define i64 @tinylamb_ht_probe_u128_s0(ptr %d) {\n"
          "entry:\n"
          "  ret i64 0\n"
          "}\n",
          encoding="utf-8",
      )
      (d / "jit_stats-0.json").write_text(
          json.dumps({
              "kernels": [
                  {
                      "name": "tinylamb_ht_probe_u128_s4-0",
                      "tag": "tinylamb_ht_probe_u128_s4",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 4,
                      "rows": 2048,
                      "compile_us": {"total": 12500.0},
                  },
                  {
                      "name": "tinylamb_ht_probe_u128_s0-1",
                      "tag": "tinylamb_ht_probe_u128_s0",
                      "tier": "A",
                      "compiled": 1,
                      "executed": 2,
                      "rows": 512,
                      "compile_us": {"total": 9500.0},
                  },
              ]
          }),
          encoding="utf-8",
      )
      c = jg.analyze_dump_dir("sql", d, objdump_bin=None)
      self.assertEqual(c["totals"]["ht_probe_fns"], 2)
      self.assertEqual(c["totals"]["ht_probe_prefetch_req_fns"], 1)
      self.assertEqual(c["totals"]["ht_probe_prefetch_fns"], 1)
      self.assertEqual(c["jit_stats"]["ht_probe_compile_ms"]["count"], 2)
      su, _ = jg.build_scale_up_report(
          {"sql": c},
          stats_paths_by_label={"sql": []},
          log_paths_by_label={"sql": []},
      )
      gp = su["corpora"]["sql"]["gp_active_modules"]
      self.assertEqual(gp["active_ht_count"], 1)
      self.assertEqual(gp["ht_kernel_count"], 2)
      self.assertEqual(gp["pct_of_ht_kernels"], 50.0)

  def test_detect_l29_gp_markers_scopes_prefetch_to_gp_function(self) -> None:
    sibling_prefetch_ir = (
        "define i64 @fn_gp_without_pf(ptr %d) {\n"
        "entry:\n"
        "  br label %p.gp.walk\n"
        "p.gp.walk:\n"
        "  ret i64 0\n"
        "}\n"
        "define i64 @fn_sibling_with_pf(ptr %d) {\n"
        "entry:\n"
        "  call void @llvm.prefetch.p0(ptr %d, i32 0, i32 1, i32 1) #1\n"
        "  ret i64 0\n"
        "}\n"
        "attributes #1 = { nocallback nofree nosync nounwind willreturn }\n"
    )
    neg = jg._detect_l29_gp_markers(sibling_prefetch_ir)
    self.assertEqual(neg["gp_fns"], ["fn_gp_without_pf"])
    self.assertEqual(neg["prefetch_calls"], 0)
    self.assertFalse(neg["has_l29_gp_marker"])

    same_fn_ir = (
        "define i64 @fn_gp_with_pf(ptr %d) {\n"
        "entry:\n"
        "  br label %p.gp.walk\n"
        "p.gp.walk:\n"
        "  call void @llvm.prefetch.p0(ptr %d, i32 0, i32 1, i32 1) #1\n"
        "  ret i64 0\n"
        "}\n"
        "define i64 @fn_unrelated(ptr %d) {\n"
        "entry:\n"
        "  ret i64 0\n"
        "}\n"
        "attributes #1 = { nocallback nofree nosync nounwind willreturn }\n"
    )
    pos = jg._detect_l29_gp_markers(same_fn_ir)
    self.assertEqual(pos["gp_fns"], ["fn_gp_with_pf"])
    self.assertEqual(pos["prefetch_calls"], 1)
    self.assertTrue(pos["has_l29_gp_marker"])


if __name__ == "__main__":
  unittest.main()
