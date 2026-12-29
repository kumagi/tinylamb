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
"""jit-ir-gate: LLVM IR, native object, and JIT telemetry hard gate (plan §7.2).

Inspects one or more `TINYLAMB_JIT_DUMP_DIR` directories containing:
  - `<tag>-<seq>.pre.ll`  (verified pre-optimization LLVM IR)
  - `<tag>-<seq>.ll`      (post-optimization LLVM IR)
  - `<tag>-<seq>.o`       (emitted ELF/native object, via `llvm-objdump-23`)
  - `jit_stats*.json[l]`  (per-kernel `compiled`/`executed` + 6-stage
                           `compile_us`: tm, ir_build, verify, middle_end,
                           backend, jitlink, total)

Also scans production C++ under `expression/` and `executor/` for
`MemoryEffects::unknown`, and optionally records auxiliary `llvm-mca-23`
throughput summaries (`--mca`).

Pass labeled dump dirs to evaluate all corpora in one run:
  --dump-dir jit_test=/path/to/jt --dump-dir sql=/path/to/sql \\
  --dump-dir tpcds=/path/to/tpcds --dump-dir const_div=/path/to/q3
Or pass a single unlabeled `--dump-dir /path` (label `default`) with optional
`--scope {all,jit_test,sql,tpcds,const_div}`.
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import dataclasses
import hashlib
import json
import math
from pathlib import Path
import re
import shutil
import subprocess
import sys
from typing import Any, Iterable

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
  sys.path.insert(0, str(SCRIPT_DIR))
import check_wiring as cw  # noqa: E402

ROOT = SCRIPT_DIR.parent
GATES = ("G0", "G1", "G2", "G3", "G4", "G5")
SCOPES = ("all", "jit_test", "sql", "tpcds", "const_div")
COMPILE_STAGES = ("tm", "ir_build", "verify", "middle_end", "backend", "jitlink", "total")
STAGE_OPT_FIRE_KEYS = (
    "unchecked_proven",
    "unchecked_guarded",
    "in_range_detected",
    "pow2_hints",
)
TRACKED_SCALE_UP_RULES = ("L25", "E21", "E22", "K16", "K17", "L12")
_SCALE_UP_KEY_TO_RULE: dict[str, str] = {
    "l25": "L25",
    "l25_auto_amac_mbuf": "L25",
    "amac_loops_lowered": "L25",
    "micro_buffers_inserted": "L25",
    "e21": "E21",
    "double_range_proven": "E21",
    "e22": "E22",
    "loop_unswitch": "E22",
    "dead_regions_removed": "E22",
    "k16": "K16",
    "sparse_touched_soa": "K16",
    "k17": "K17",
    "monomorphic_probe_spec": "K17",
    "l12": "L12",
    "partition_chains_wired": "L12",
}
_L25_MBUF_META_RE = re.compile(r'!"(?:l1_)?mbuf(?:_\d+)?"')
_L25_AMAC_LOOP_META_RE = re.compile(r'!"tinylamb\.l25\.amac"')
_L25_MBUF_LOOP_META_RE = re.compile(r'!"tinylamb\.l25\.mbuf"')
_L29_GP_LOOP_META_RE = re.compile(r'!"tinylamb\.l29\.gp"')
_IR_STR_OR_COMMENT_RE = re.compile(r'"[^"]*"|;[^\n]*')
_IR_MD_DEF_RE = re.compile(r"^!(\d+)\s*=\s*(?:distinct\s+)?!\{(.*)\}\s*$", re.M)
_IR_MD_REF_RE = re.compile(r"!(\d+)\b")
_IR_LOOP_MD_ATTACH_RE = re.compile(r"!llvm\.loop\s+!(\d+)\b")
_LLVM_CFG_SUFFIX = (
    r"(?:\.(?:preheader|loopexit|lr\.ph|split|critedge|us)(?:\.\d+|\d+)?)*"
)
_L25_MBUF_SUFFIX = (
    rf"\.mbuf_[vt](?:\.\d+|\d+)?(?:\.[hbx])?(?:\.\d+|\d+)?{_LLVM_CFG_SUFFIX}"
)
_L25_MBUF_LABEL_RE = re.compile(
    rf"^(?:[A-Za-z0-9_.$-]*{_L25_MBUF_SUFFIX}:)"
    rf"|\blabel\s+%[A-Za-z0-9_.$-]*{_L25_MBUF_SUFFIX}(?![A-Za-z0-9_.$-])",
    re.M,
)
_L25_AMAC_SUFFIX = (
    r"\.am\.(?:go|x|b|h|d|s\d+(?:\.j)?|init|ring|fill|stepchk|step|done|"
    rf"reinj|ret(?:\.skip)?)(?:\.\d+|\d+)?(?:\.[hbxtemd])?(?:\.\d+|\d+)?"
    rf"{_LLVM_CFG_SUFFIX}"
)
_L25_AMAC_LABEL_RE = re.compile(
    rf"^(?:[A-Za-z0-9_.$-]*{_L25_AMAC_SUFFIX}:)"
    rf"|\blabel\s+%[A-Za-z0-9_.$-]*{_L25_AMAC_SUFFIX}(?![A-Za-z0-9_.$-])",
    re.M,
)
_L29_GP_SUFFIX = (
    r"\.gp\.(?:init|fill|hash|pf|s1|s2|grp|walk|hop|ret|active|probe|step|"
    rf"compact|drain|done)(?:\.\d+|\d+)?(?:\.[hbxtemd])?(?:\.\d+|\d+)?{_LLVM_CFG_SUFFIX}"
)
_L29_GP_LABEL_RE = re.compile(
    rf"^(?:[A-Za-z0-9_.$-]*{_L29_GP_SUFFIX}:)"
    rf"|\blabel\s+%[A-Za-z0-9_.$-]*{_L29_GP_SUFFIX}(?![A-Za-z0-9_.$-])",
    re.M,
)
INTERPRETED_HEAVY_STAGE_MIN_ROWS = 10_000
_SCALE_UP_LOG_RULE_RE = re.compile(
    r"\b(L25|E21|E22|K16|K17|L12)\s*=\s*(-?\d+)\b", re.I
)
_SCALE_UP_LOG_KEY_RE = re.compile(
    r"\b(l25_auto_amac_mbuf|amac_loops_lowered|micro_buffers_inserted|"
    r"double_range_proven|sparse_touched_soa|monomorphic_probe_spec|"
    r"dead_regions_removed|loop_unswitch|partition_chains_wired)\s*=\s*(-?\d+)\b",
    re.I,
)
_SCALE_UP_LOG_PARTITION_CHAINS_RE = re.compile(
    r"\bpartition_chains=(-?\d+)/(-?\d+)\b"
)

# Explicit allowlist for genuinely opaque external helpers retaining
# `MemoryEffects::unknown()` at G1+ (entries are `rel_path:line_hint` or
# `rel_path` counts; must stay empty unless reviewed and justified).
JUSTIFIED_MEMORY_EFFECTS_UNKNOWN: dict[str, int] = {}

# ---------------------------------------------------------------------------
# LLVM IR regexes
# ---------------------------------------------------------------------------

_TAG_SEQ_RE = re.compile(r"^(.+)-(\d+)\.ll$")
_VEC_TYPE_RE = re.compile(r"<(?:vscale x )?(\d+) x (?:i\d+|double|float|half|ptr)>")
_INTTOPTR_RE = re.compile(r"\binttoptr\b")
_PTRTOINT_RE = re.compile(r"\bptrtoint\b")
_ALLOCA_RE = re.compile(r"\balloca\b")
_WITH_OVF_RE = re.compile(r"\bllvm\.[su](?:add|sub|mul)\.with\.overflow\b")
_MASKED_IO_RE = re.compile(r"\bllvm\.masked\.(?:load|store|gather|scatter)\b")
_COMPRESSSTORE_RE = re.compile(r"\bllvm\.masked\.compressstore\b")
_BM_SCAN_LABEL_RE = re.compile(r"^bm\.scan[^\s:]*:", re.M)
_BM_SCAN_B_RE = re.compile(r"bm\.scan\.b")
_NULL_RMW_LABEL_RE = re.compile(r"^(?:nb\.z|vn\.z|vn\.hi)(?:[.\d][^\s:]*)?:", re.M)
_DEREF_PARAM_RE = re.compile(r"\bdereferenceable(?:_or_null)?\s*\(\s*\d+\s*\)")
_DEREF_ASSUME_RE = re.compile(r'"dereferenceable(?:_or_null)?"\s*\(')
_DEREF_MD_RE = re.compile(r"!dereferenceable(?:_or_null)?\b")
_NONNULL_ATTR_RE = re.compile(r"\bnonnull\b")
_ALIGN_ATTR_RE = re.compile(r"\balign\s+\d+\b")
_RANGE_MD_RE = re.compile(r"!range\b")
_TARGET_FEATURES_RE = re.compile(r'"target-features"="([^"]*)"')
_TARGET_CPU_RE = re.compile(r'"target-cpu"="([^"]*)"')

# Strictly forbidden fast-math flags (plan §1: NO fast/reassoc/contract/nsz).
_FORBIDDEN_FMF = frozenset({"fast", "reassoc", "contract", "nsz"})
_FMF_INST_RE = re.compile(
    r"\b(?:fadd|fsub|fmul|fdiv|frem|fneg|fcmp|select|phi|call|invoke)\s+"
    r"((?:(?:nnan|ninf|nsz|arcp|contract|afn|reassoc|fast)\s+)+)"
)
_FMF_ATTR_RE = re.compile(
    r'"(?:unsafe-fp-math|no-signed-zeros-fp-math|allow-reassoc)"="true"'
    r'|"fp-contract"="(?:fast|fast-honor-pragmas)"'
)
_LLVM_FMA_RE = re.compile(r"@llvm\.(?:fma|fmuladd)\.")
_CALL_OR_INVOKE_RE = re.compile(r"\b(?:call|invoke)\b")
# F1/F2/L7 compiled join probe/build (`JitHtProbeStage` + `tinylamb_enc_dict_probe`)
# entry points and the subset requiring L7 software prefetch (`@llvm.prefetch`).
_HT_PROBE_FN_RE = re.compile(
    r"^(?:tinylamb_ht_probe_(?:heads|pairs|first_hit|direct|bitset|singleton|"
    r"swiss16|star_step(?:_(?:direct(?:_s[0-9a-f]+)?|bitset|singleton))?|"
    r"u128(?:_s[0-9a-f]+)?|multi_i64|composite(?:_s[0-9a-f]+)?)|"
    r"tinylamb_ht_build_flat16|tinylamb_enc_dict_probe)$"
)
_HT_PROBE_STAGE_FN_RE = re.compile(
    r"^(?:tinylamb_ht_probe_(?:heads|pairs|first_hit|direct|bitset|singleton|"
    r"swiss16|star_step(?:_(?:direct(?:_s[0-9a-f]+)?|bitset|singleton))?|"
    r"u128(?:_s[0-9a-f]+)?|multi_i64|composite(?:_s[0-9a-f]+)?)|"
    r"tinylamb_ht_build_flat16)$"
)
_HT_PROBE_KERNEL_TAG_RE = re.compile(
    r"^(?:tinylamb_ht_probe_(?:stage|heads|pairs|first_hit|direct|bitset|"
    r"singleton|swiss16|star_step(?:_(?:direct(?:_s[0-9a-f]+)?|bitset|"
    r"singleton))?|u128(?:_s[0-9a-f]+)?|multi_i64|composite(?:_s[0-9a-f]+)?)|"
    r"tinylamb_ht_build_flat16)$"
)
_HT_PROBE_PREFETCH_REQ_RE = re.compile(
    r"^(?:tinylamb_ht_probe_(?:heads|pairs|first_hit|direct|swiss16|"
    r"star_step(?:_direct(?:_s[0-9a-f]+)?)?|u128(?:_s[4-7])?|multi_i64|"
    r"composite(?:_s[0-9a-f]+)?)|tinylamb_ht_build_flat16)$"
)
_PREFETCH_CALL_RE = re.compile(r"\bcall\s+void\s+@llvm\.prefetch")
_NON_INTRINSIC_CALL_RE = re.compile(r"\b(?:call|invoke)\b[^@\n]*@(?!llvm\.)")
# A7-2 / A8-3: Embedded LLVM bitcode runtime helpers (`expression/jit_runtime_bc.cpp`).
# Every `@TinylambBc*` call in non-Tier-D modules must be inlined away by the
# middle-end so zero residual calls survive into `.ll`.
_BC_HELPER_CALL_RE = re.compile(
    r'\b(?:call|invoke)\b[^\n]*@"?TinylambBc[A-Za-z0-9_]*"?\s*\('
)
# C3/S1-S5 encoded-read, F5 window, and K15 sort stage entry points.
_ENCODED_READ_FN_RE = re.compile(
    r"^(?:tinylamb_encoded_stage|tinylamb_enc_(?:dict_filter_u8|"
    r"dict_filter_u16_u32|dict_probe|forbp_unpack_fl|rowref_gather))$"
)
_WINDOW_STAGE_FN_RE = re.compile(
    r"^tinylamb_win_(?:boundary_mask|rank|nav|"
    r"rows_(?:count|sum|avg)(?:_null)?|"
    r"(?:double|daba)_(?:rows_u|range_u|whole|bounded))$"
)
_SORT_STAGE_FN_RE = re.compile(
    r"^tinylamb_sort_(?:norm_cols|norm_rows|fence_cols|cmp_rows)$"
)
# C4 narrow-width lanes kept in-loop: >= 8-lane i8/i16/i32 vectors.
_NARROW_VEC_RE = re.compile(r"<(\d+) x i(8|16|32)>")

# Constant-RHS integer division/remainder in LLVM IR (for spotting const-div
# modules even without a dedicated --dump-dir const_div=...).
_CONST_DIV_IR_RE = re.compile(
    r"\b(?:sdiv|srem|udiv|urem)\s+(?:exact\s+)?"
    r"(?:i\d+|<\d+ x i\d+>)\s+[^,\n]+,\s*"
    r"(?:-?\d+\b|splat\s*\(\s*i\d+\s+-?\d+\s*\)|<[^>]*\bi\d+\s+-?\d+[^>]*>)"
)
_STAGE_OPT_CANDIDATE_IR_RE = re.compile(
    r"(?:"
    r"@llvm\.[su](?:add|sub|mul)\.with\.overflow\."
    r"(?:v\d+)?i(?:8|16|32|64)\b"
    r"|\b(?:mul|sdiv|srem|udiv|urem)\s+"
    r"(?:(?:nuw|nsw|exact)\s+)*"
    r"(?:i(?:8|16|32|64)\b|<\d+\s+x\s+i(?:8|16|32|64)>)"
    r")"
)


_STAGE_OPT_INT_OVF_OR_DIV_IR_RE = re.compile(
    r"(?:"
    r"@llvm\.[su](?:add|sub|mul)\.with\.overflow\."
    r"(?:v\d+)?i(?:8|16|32|64)\b"
    r"|\b(?:sdiv|srem|udiv|urem)\s+"
    r"(?:(?:nuw|nsw|exact)\s+)*"
    r"(?:i(?:8|16|32|64)\b|<\d+\s+x\s+i(?:8|16|32|64)>)"
    r")"
)
_DEC64_STAGE_LABEL_RE = re.compile(
    r"^dec\.(?:align|lit|cmp|mulsc|outsc|mulhi)\.(?:ok|bad)(?:\.?\d+)?$"
)


def _has_stage_opt_candidate(ir: str) -> bool:
  """Return True if non-declare, non-comment IR has non-i128 integer ops.

  Unboxed kDec64 SIMD scalar_stage modules emit plain `mul` partial products
  for 64x64->128 overflow checks (not INT64 StageOpt candidates). Only exempt
  plain `mul` inside `dec.*` basic blocks so mixed kDec64 + INT64 modules
  still report INT64 `mul` outside `dec.*` as StageOpt candidates; inside
  `dec.*` blocks still require absence of checked integer overflow intrinsics
  and integer div/rem.
  """
  in_dec64_bb = False
  for raw in ir.splitlines():
    code = raw.split(";", 1)[0].strip()
    if not code or code.startswith("declare ") or code.startswith("target "):
      continue
    if code.startswith("define ") or code == "}":
      in_dec64_bb = False
      continue
    if code.endswith(":"):
      lbl_m = _BB_LABEL_RE.match(code)
      in_dec64_bb = bool(
          lbl_m and _DEC64_STAGE_LABEL_RE.match(lbl_m.group(1))
      )
      continue
    pattern = (
        _STAGE_OPT_INT_OVF_OR_DIV_IR_RE
        if in_dec64_bb
        else _STAGE_OPT_CANDIDATE_IR_RE
    )
    if pattern.search(code):
      return True
  return False

_DEFINE_FN_RE = re.compile(
    r"^(define\s+[^\n]*?@(?:\"([^\"]+)\"|([A-Za-z0-9_.$]+))\s*\([^\n]*)\{\s*(?:;[^\n]*)?$",
    re.M,
)
_LSHR6_RE = re.compile(r"(%[A-Za-z0-9_.$]+)\s*=\s*lshr\s+(?:exact\s+)?i64\s+[^,\n]+,\s*6\b")
_LSHR_BM_RE = re.compile(r"(%[A-Za-z0-9_.$]+)\s*=\s*lshr\s+(?:exact\s+)?i64\s+[^,\n]+,\s*[356]\b")
_GEP_I64_RE = re.compile(
    r"(%[A-Za-z0-9_.$]+)\s*=\s*getelementptr\s+(?:(?:inbounds|nuw|nusw)\s+)*"
    r"(?:i64|\[\s*8\s+x\s+i8\s*\]),\s*ptr\s+(%[A-Za-z0-9_.$]+),\s*i64\s+(%[A-Za-z0-9_.$]+)"
)
_GEP_BM_RE = re.compile(
    r"(%[A-Za-z0-9_.$]+)\s*=\s*getelementptr\s+(?:(?:inbounds|nuw|nusw)\s+)*"
    r"(?:i8|i32|i64|\[\s*8\s+x\s+i8\s*\]),\s*ptr\s+(%[A-Za-z0-9_.$]+),\s*i64\s+(%[A-Za-z0-9_.$]+)"
)
_LOAD_I64_RE = re.compile(r"=\s*load\s+(?:atomic\s+)?i64,\s*ptr\s+(%[A-Za-z0-9_.$]+)\b")
_STORE_I64_RE = re.compile(r"\bstore\s+(?:atomic\s+)?i64\s+[^,\n]+,\s*ptr\s+(%[A-Za-z0-9_.$]+)\b")
_LOAD_BM_RE = re.compile(r"=\s*load\s+(?:atomic\s+)?i(?:8|32|64),\s*ptr\s+(%[A-Za-z0-9_.$]+)\b")
_STORE_BM_RE = re.compile(r"\bstore\s+(?:atomic\s+)?i(?:8|32|64)\s+[^,\n]+,\s*ptr\s+(%[A-Za-z0-9_.$]+)\b")

_COLD_FN_SUFFIX_RE = re.compile(r"(?:_cold|_warm|_gen|_replay|_fallback|_slow)$")
_SOLO_PROMOTABLE_SUFFIX_RE = re.compile(r"(?:_warm|_gen)$")
_MANGLE_SUFFIX_RE = re.compile(r"\$tl\d+$")
DEFAULT_MAX_PER_FN_RSP_G5 = 0.08
STRICT_MAX_PER_FN_RSP = 0.05

# G4 execution-aware quality check regexes.
_NO_LICM_MD_RE = re.compile(r'"llvm\.(?:loop\.)?licm\.disable"')
_NO_LICM_ATTR_RE = re.compile(r'"tinylamb\.no_licm"')
_LLVM_MEMSET_RE = re.compile(r"@llvm\.memset\.")
_HOT_PROJ_LOOP_RE = re.compile(r"^(?:simd\.hot|stage_hot)\b", re.M)
_REDUCE_SEL_GEN_CALL_RE = re.compile(r"@tinylamb_reduce_stage_gen\b")
_REDUCE_SLICE_HELPER_RE = re.compile(
    r"@Tinylamb(?:CompareText|Like|LiteralSlice|Numeric|Decimal)\b"
)
_BB_LABEL_RE = re.compile(r"^([A-Za-z0-9_.$][A-Za-z0-9_.$-]*):(?:\s*;.*)?$")
_SSA_DEF_RE = re.compile(r"^\s*(%[A-Za-z0-9_.$]+)\s*=")
_BR_TARGET_RE = re.compile(r"\blabel\s+%([A-Za-z0-9_.$-]+)")
_LOAD_INST_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*load\s+(?!volatile\b)(?!atomic\b)"
    r"[^,\n]+,\s*ptr\s+(%[A-Za-z0-9_.$]+)\b"
)
_ALLOCA_DEF_RE = re.compile(r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*alloca\b", re.M)
_HELPER_CALL_ARGS_RE = re.compile(r"\bcall\b[^\n@]*@Tinylamb\w+\(([^\n]*)\)")
_SSA_NAME_RE = re.compile(r"%[A-Za-z0-9_.$]+")
_LOAD_VOLATILE_RE = re.compile(r"=\s*load\s+volatile\b")
_GEP_CONST_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*getelementptr\s+(?:(?:inbounds|nuw|nusw)\s+)*"
    r"[^,\n]+,\s*ptr\s+(%[A-Za-z0-9_.$]+)((?:,\s*i\d+\s+-?\d+)+)\s*$"
)
_STORE_PTR_RE = re.compile(r"^\s*store\s+(?:volatile\s+|atomic\s+)?[^,\n]+,\s*ptr\s+(%[A-Za-z0-9_.$]+)\b")
_READONLY_PARAM_RE = re.compile(r"\bptr\b(?=[^,]*\breadonly\b)[^,]*(%[A-Za-z0-9_.$]+)")
_NOALIAS_READONLY_PARAM_RE = re.compile(
    r"\bptr\b(?=[^,]*\bnoalias\b)(?=[^,]*\breadonly\b)[^,]*(%[A-Za-z0-9_.$]+)"
)
_COLD_LOOP_BB_RE = re.compile(
    r"^(?:k5b\.|dk\.miss|dk\.mchk|dk\.mst|dk\.null|exact\.|lazy\.exact|"
    r"overflow|reject|slow|deopt|oob|err|fail|miss|rsel\.t|s7\.sp)"
)
_CALL_INST_RE = re.compile(
    r"^\s*(?:%[A-Za-z0-9_.$]+\s*=\s*)?"
    r"(?:(?:tail|musttail|notail)\s+)?(?:call|invoke)\b"
)
_CALL_CALLEE_RE = re.compile(
    r'(@(?:"[^"]+"|[A-Za-z0-9_.$]+)|%[A-Za-z0-9_.$]+)\s*\('
)
_SAFE_INTRINSIC_CALLEE_RE = re.compile(
    r'^@"?llvm\.(?:prefetch(?:\.[A-Za-z0-9_.$]+)?|'
    r"lifetime\.(?:start|end)(?:\.[A-Za-z0-9_.$]+)?|"
    r"assume|dbg\.[A-Za-z0-9_.$]+|experimental\.noalias\.scope\.decl)\"?$"
)
_READONLY_CALL_ATTR_RE = re.compile(
    r"\b(?:readonly|readnone)\b"
    r"|\bmemory\(\s*(?:(?:argmem|inaccessiblemem|errnomem|target_mem\d*)\s*:\s*)?(?:none|read)"
    r"(?:\s*,\s*(?:(?:argmem|inaccessiblemem|errnomem|target_mem\d*)\s*:\s*)?(?:none|read))*\s*\)"
)
_ATTR_GROUP_DEF_RE = re.compile(r"^attributes\s+(#\d+)\s*=\s*\{([^}]*)\}")
_ATTR_GROUP_REF_RE = re.compile(r"#\d+\b")
_DECLARE_OR_DEFINE_RE = re.compile(r"^(?:declare|define)\b")
_CALLEE_NAME_DEF_RE = re.compile(r'(@(?:"[^"]+"|[A-Za-z0-9_.$]+))\s*\(')
_CALL_SUFFIX_CUT_RE = re.compile(r"\b(?:to|unwind)\s+label\b|,\s*!")
_QUOTED_STR_RE = re.compile(r'"(?:[^"\\]|\\.)*"')
_GEP_I8_CONST_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*getelementptr\s+(?:(?:inbounds|nuw|nusw)\s+)*"
    r"i8,\s*ptr(?:\s+addrspace\(\d+\))?\s+(%[A-Za-z0-9_.$]+),\s*i\d+\s+(-?\d+)\s*$"
)
_INVARIANT_LOAD_MD_RE = re.compile(r",\s*!invariant\.load\b")
_GEP_ANY_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*getelementptr\s+(?:(?:inbounds|nuw|nusw)\s+)*"
    r"[^,\n]+,\s*ptr(?:\s+addrspace\(\d+\))?\s+(%[A-Za-z0-9_.$]+)(?:,|\s|$)"
)
_PTR_CAST_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*(?:bitcast|addrspacecast)\s+"
    r"ptr(?:\s+addrspace\(\d+\))?\s+(%[A-Za-z0-9_.$]+)\s+to\s+ptr\b"
)
_PHI_PTR_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*phi\s+(?:[a-z]+\s+)*"
    r"ptr(?:\s+addrspace\(\d+\))?\s+(.+)$"
)
_PHI_INCOMING_VAL_RE = re.compile(r"\[\s*([^,\]]+),")
_SELECT_PTR_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*select\s+(?:[a-z]+\s+)*i1\s+[^,]+,\s*"
    r"ptr(?:\s+addrspace\(\d+\))?\s+([^,]+),\s*"
    r"ptr(?:\s+addrspace\(\d+\))?\s+([^,\s]+)"
)
_LOAD_ANY_INST_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*load\s+(?:volatile\s+|atomic\s+)?"
    r"[^,\n]+,\s*ptr(?:\s+addrspace\(\d+\))?\s+(%[A-Za-z0-9_.$]+)\b"
)
_STORE_ANY_PTR_RE = re.compile(
    r"^\s*store\s+(?:volatile\s+|atomic\s+)?[^,\n]+,\s*"
    r"ptr(?:\s+addrspace\(\d+\))?\s+(%[A-Za-z0-9_.$]+)\b"
)
_EXPLAIN_PIPELINE_RE = re.compile(r"\b(?:Pipeline|Stage)\s*(?:#|\d+|\[)", re.I)
_EXPLAIN_MAT_BOUND_RE = re.compile(
    r"\b(?:Materialize|StageMaterialize|HashBuild|HashJoinBuild|HashAggregate|"
    r"GroupAgg|ExternalSort|SortSink|TopNSink|SpillSink|WindowSink)\b"
)
_EXPLAIN_RUNTIME_PIPELINE_LINE_RE = re.compile(
    r"Pipeline:\s+(Stage\s+\d+.*?)\bdop=\d+([^\n\"]*)"
)
_EXPLAIN_STAGE_HDR_RE = re.compile(r"\bStage\s+\d+\s*\(([^)]+)\)")
_EXPLAIN_EXPLICIT_MAT_RE = re.compile(r"\b(?:Materialize|StageMaterialize)\b")
_EXPLAIN_FUSED_REDUCE_RE = re.compile(r"\bfused_reduce_stages=(\d+)\b")
# P1-2(a): FilterOp predicates evaluated inside the ungrouped reduce kernel.
_EXPLAIN_FUSED_FILTER_REDUCE_RE = re.compile(
    r"\bfused_filter_reduce_batches=(\d+)\b"
)
_EXPLAIN_SEL_COMPACT_RE = re.compile(r"\bselection_compactions=(\d+)\b")
_EXPLAIN_HT_PROBE_LLVM_ROWS_RE = re.compile(r"\bht_probe_llvm_rows=(\d+)\b")
_EXPLAIN_HT_PROBE_CPP_FB_ROWS_RE = re.compile(
    r"\bht_probe_cpp_fallback_rows=(\d+)\b"
)
_EXPLAIN_FANOUT_GROUPS_RE = re.compile(r"\bfanout_groups=(\d+)\b")
_EXPLAIN_FANOUT_BRANCHES_RE = re.compile(r"\bfanout_branches=(\d+)\b")
_EXPLAIN_MORSEL_REFILLS_RE = re.compile(r"\bmorsel_refills=(\d+)/(\d+)\b")
_EXPLAIN_PARTITION_CHAINS_RE = re.compile(r"\bpartition_chains=(\d+)/(\d+)\b")
_EXPLAIN_LAMB_FUSED_BATCHES_RE = re.compile(r"\blamb_fused_jit_batches=(\d+)\b")
_EXPLAIN_LAMB_SELECT_BATCHES_RE = re.compile(r"\blamb_select_jit_batches=(\d+)\b")
_EXPLAIN_LAMB_ENCODED_BATCHES_RE = re.compile(
    r"\blamb_encoded_jit_batches=(\d+)\b"
)
_EXPLAIN_LAMB_PROJECT_BATCHES_RE = re.compile(
    r"\blamb_project_jit_batches=(\d+)\b"
)
_EXPLAIN_LAMB_GROUP_BATCHES_RE = re.compile(r"\blamb_group_jit_batches=(\d+)\b")
_EXPLAIN_PIPELINE_LINE_RE = re.compile(r'Pipeline:[^\n"]*')
_EXPLAIN_INTERPRETED_STAGES_RE = re.compile(r"\binterpreted_stages=(\d+)\b")
_EXPLAIN_JIT_KERNEL_STAGES_RE = re.compile(r"\bjit_kernel_stages=(\d+)\b")
_EXPLAIN_OBS_ROWS_RE = re.compile(r"\bobs_rows=(\d+)\b")
_EXPLAIN_STAGE_IO_ROWS_RE = re.compile(
    r"\bstage_io\[\d+\]\{[^}]*\brows=(\d+)\b"
)
_EXPLAIN_ANY_LAMB_JIT_BATCHES_RE = re.compile(
    r"\blamb_(?:(?:select|dict|rle|encoded|for|project|fused|group)_jit"
    r"|agg_fused)_batches=(\d+)\b"
)
_EXPLAIN_FUSED_EXEC_BATCHES_RE = re.compile(
    r"\bfused_(?:filter_reduce|map_group_agg|star_group_agg)_batches=(\d+)\b"
)
_EXPLAIN_JIT_COMPILES_RE = re.compile(r"\bjit_compiles=(\d+)\b")
_EXPLAIN_JIT_COMPILE_MS_RE = re.compile(
    r"\bjit_compile_ms=([0-9]+(?:\.[0-9]+)?)\b"
)
_ALIAS_SCOPE_MD_RE = re.compile(r"!alias\.scope\b")
_TARGET_DECL_LINE_RE = re.compile(
    r"^target\s+(?:datalayout|triple)\s*=.*$", re.M
)
_NUMERIC_IR_RE = re.compile(
    r"@Tinylamb(?:ReadNumericLeaf|StoreNumericParts|"
    r"Numeric[A-Za-z0-9_]*|Decimal[A-Za-z0-9_]*)\b|\bi128\b"
)
_PTRTOINT_ASSIGN_RE = re.compile(r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*ptrtoint\b")
_ALIGN_OR_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*or\s+(?:disjoint\s+)?i64\s+"
    r"(%[A-Za-z0-9_.$]+),\s*(%[A-Za-z0-9_.$]+)"
)
_ALIGN_AND_MASK_RE = re.compile(
    r"^\s*(%[A-Za-z0-9_.$]+)\s*=\s*and\s+i64\s+(%[A-Za-z0-9_.$]+),\s*(?:15|31|63)\b"
)
_DEAD_LOOP_ALLOWED_OP_RE = re.compile(
    r"^(?:%[A-Za-z0-9_.$]+\s*=\s*(?:phi|add|sub|icmp)\b|br\b)"
)
SINGLE_FN_MODULE_KINDS = ("reduce", "group_agg", "ht_probe", "enc_codec")
# Explicit per-kind defined-function caps for non-Tier-D modules at G5.
# Lazy single-function kinds stay strictly <= 1; kinds with intentional
# outlined/bundled helpers list their exact cap so regressions fail G5:
#   - `window`: 2 (`tinylamb_win_{double,daba}_bounded` + `ws.{dbl,daba}.step`)
#   - `sort`: 3 (`tinylamb_sort_stage` variant + private `enc_key`/`fence_row`)
DEFAULT_MAX_FNS_BY_KIND: dict[str, int] = {
    **{k: 1 for k in SINGLE_FN_MODULE_KINDS},
    "window": 2,
    "sort": 3,
}
# Per-kind cap on outlined `internal preserve_mostcc` `cold` `noinline` slow-path
# helpers excluded from `max_fns_per_module_by_kind` (M14 Hot/Cold ABI split).
# Keep `group_agg` at 1 so extra or hot helpers still fail `DEFAULT_MAX_FNS_BY_KIND`.
MAX_COLD_PRESERVE_MOST_HELPERS_BY_KIND: dict[str, int] = {
    "group_agg": 1,
    "ht_probe": 1,
}
_NON_INTRINSIC_CALLEE_RE = re.compile(
    r'\b(?:call|invoke)\b([^@\n]*)@(?:"([^"]+)"|([A-Za-z0-9_.$]+))'
)
_COLD_ATTR_RE = re.compile(r"\bcold\b")
_NOINLINE_ATTR_RE = re.compile(r"\bnoinline\b")
# Calibrated Wave 5 per-kind G5 compile-latency ceilings (ms) for non-Tier-D
# modules (all strictly below Wave 4 regressions on split kinds: reduce 63.7->
# 21.3ms, window 45.4->22.0ms, group_agg 56.4->33.5ms, ht_probe 18.0->16.5ms).
# Wave 6 P1-1 split the 5-kernel Tier B `tinylamb_encoded_codec_stage`
# module (190ms in jit_test) into lazy single-function Tier A `enc_codec`
# kernels (<= 36.5ms); per-expression `tinylamb_encoded_stage` (`encoded`,
# Tier B, S1-S5 conjunct helpers) peaks at ~61ms.
DEFAULT_MAX_COMPILE_MS_BY_KIND: dict[str, float] = {
    "reduce": 30.0,
    "window": 30.0,
    "ht_probe": 30.0,
    "group_agg": 40.0,
    "scalar_stage": 35.0,
    "sort": 55.0,
    "encoded": 80.0,
    "enc_codec": 45.0,
}
DEFAULT_MAX_COMPILE_MS_JIT_TEST_OVERRIDES: dict[str, float] = {
    "scalar_stage": 65.0,
}
# Ratcheted to 0 after Wave 7 Phase 7.1 fixed the last constant-false
# `scalar_stage_gen` loop in `jit_test` (`dead_loops 1 -> 0`; Wave 5 P0-2 fixed
# the earlier 3 COUNT(*)/soa_cnt loops). All corpora require strictly 0.
JIT_TEST_PREEXISTING_DEAD_SCALAR_LOOPS = 0
# Ratcheted to 0 after Wave 8 Phase 8.1 (w8-jit-fixes, 14b1b788e) eliminated
# all non-alignment string-handle `ptrtoint` sites across all 9 corpora.
JIT_TEST_PREEXISTING_NON_NUMERIC_PTRTOINT = 0
_EXPLAIN_BLOCKING_SINK_KINDS = frozenset({
    "HashAggregate",
    "GroupAgg",
    "HashBuild",
    "HashJoinBuild",
    "BufferedSort",
    "ExternalSort",
    "SortSink",
    "TopNSink",
    "SpillSink",
    "WindowSink",
    "Materialize",
    "StageMaterialize",
})

# ---------------------------------------------------------------------------
# llvm-objdump regexes
# ---------------------------------------------------------------------------

_SECTION_HDR_RE = re.compile(r"^Disassembly of section\s+(\S+):")
_OBJ_FN_RE = re.compile(r"^[0-9a-fA-F]+\s+<([^>]+)>:\s*$")
_OBJ_INSN_RE = re.compile(
    r"^\s*[0-9a-fA-F]+:\s+(?:[0-9a-fA-F]{2}\s+)+\s*([A-Za-z][A-Za-z0-9.]*)(?:\s+(.*))?$"
)
_OBJ_RELOC_RE = re.compile(r"^\s+[0-9a-fA-F]+:\s+(R_[A-Z0-9_]+)\s+(\S+)")
_RSP_MEM_RE = re.compile(r"\(%rsp(?:,|\))")
_ZMM_RE = re.compile(r"%zmm\d+\b")
_YMM_RE = re.compile(r"%ymm\d+\b")
_IDIV_RE = re.compile(r"^idiv[bwlq]?$")
_UDIV_RE = re.compile(r"^div[bwlq]?$")
_MOVABS_RE = re.compile(r"^movabs[bwlq]?$")
_VPCOMPRESS_RE = re.compile(r"^vpcompress[bwdq]$")
_NEON_VEC_RE = re.compile(r"\bv\d+\.(?:16b|8b|8h|4h|4s|2s|2d)\b")
_MEM_EFFECTS_UNKNOWN_RE = re.compile(r"\bMemoryEffects::unknown\s*\(")


def is_hot_function(name: str) -> bool:
  """Return True if a JIT function name represents a hot (non-cold/warm/gen) fn."""
  base = _MANGLE_SUFFIX_RE.sub("", name)
  if _COLD_FN_SUFFIX_RE.search(base):
    return False
  return True


def _is_solo_promotable_function(name: str) -> bool:
  """Return True if a JIT function name ends with `_warm` or `_gen` (before `$tl<N>`)."""
  return bool(_SOLO_PROMOTABLE_SUFFIX_RE.search(_MANGLE_SUFFIX_RE.sub("", name)))


def _format_fn_list(fns: list[str], cap: int = 10) -> str:
  if not fns:
    return ""
  shown = ", ".join(fns[:cap])
  extra = f", +{len(fns) - cap} more" if len(fns) > cap else ""
  return f", fns=[{shown}{extra}]"


def _iter_ir_functions(ir: str) -> Iterable[tuple[str, str]]:
  """Yield `(fn_name, body_text)` for each `define` in an LLVM IR module."""
  for m in _DEFINE_FN_RE.finditer(ir):
    name = m.group(2) or m.group(3)
    start = m.end()
    end = ir.find("\n}", start)
    body = ir[start:end if end >= 0 else len(ir)]
    yield name, body


def _iter_ir_functions_with_header(ir: str) -> Iterable[tuple[str, str, str]]:
  """Yield `(fn_name, header, body_text)` for each `define` in an IR module."""
  for m in _DEFINE_FN_RE.finditer(ir):
    hdr = m.group(1)
    name = m.group(2) or m.group(3)
    start = m.end()
    end = ir.find("\n}", start)
    body = ir[start:end if end >= 0 else len(ir)]
    yield name, hdr, body


def _split_basic_blocks(body: str) -> list[tuple[str, list[str]]]:
  """Split an LLVM function body into ordered `(label, lines)` basic blocks."""
  blocks: list[tuple[str, list[str]]] = []
  cur_label: str | None = None
  cur_lines: list[str] = []
  for ln in body.splitlines():
    m = _BB_LABEL_RE.match(ln)
    if m:
      if cur_label is not None:
        blocks.append((cur_label, cur_lines))
      elif any(s.strip() for s in cur_lines):
        blocks.append(("entry", cur_lines))
      cur_label = m.group(1)
      cur_lines = []
    else:
      cur_lines.append(ln)
  if cur_label is not None:
    blocks.append((cur_label, cur_lines))
  elif any(s.strip() for s in cur_lines):
    blocks.append(("entry", cur_lines))
  return blocks


def _find_hot_loops(
    blocks: list[tuple[str, list[str]]],
) -> tuple[list[tuple[int, int, set[int]]], dict[int, set[int]]]:
  """Return `(header, latch, blocks)` of every non-cold natural loop + dominators."""
  if not blocks:
    return [], {}
  label_to_idx = {lbl: idx for idx, (lbl, _) in enumerate(blocks)}
  # Build CFG edges (stripping `;` comments so `; preds = ...` never creates
  # phantom edges) and compute exact dominators so backedges are exact
  # regardless of LLVM's basic-block layout order.
  preds: dict[int, set[int]] = defaultdict(set)
  edges: list[tuple[int, int]] = []
  for idx, (_lbl, lines) in enumerate(blocks):
    for ln in lines:
      code = ln.split(";", 1)[0]
      for tgt in _BR_TARGET_RE.findall(code):
        tidx = label_to_idx.get(tgt)
        if tidx is None:
          continue
        preds[tidx].add(idx)
        edges.append((idx, tidx))

  n_bb = len(blocks)
  reachable: set[int] = {0}
  rwork = [0]
  succs: dict[int, list[int]] = defaultdict(list)
  for s, d in edges:
    succs[s].append(d)
  while rwork:
    cur = rwork.pop()
    for nx in succs.get(cur, ()):
      if nx not in reachable:
        reachable.add(nx)
        rwork.append(nx)

  dom: dict[int, set[int]] = {0: {0}}
  for b in reachable:
    if b != 0:
      dom[b] = set(reachable)
  changed = True
  while changed:
    changed = False
    for b in reachable:
      if b == 0:
        continue
      rps = [p for p in preds.get(b, ()) if p in reachable]
      if not rps:
        continue
      new_d = set.intersection(*(dom[p] for p in rps)) | {b}
      if new_d != dom[b]:
        dom[b] = new_d
        changed = True

  backedges = [
      (src, dst)
      for src, dst in edges
      if src in reachable and dst in dom[src]
  ]

  loops_with_latch: list[tuple[int, int, set[int]]] = []
  for latch, header in backedges:
    if _COLD_LOOP_BB_RE.match(blocks[header][0]):
      continue
    lset = {header, latch}
    work = [latch]
    while work:
      cur = work.pop()
      if cur == header:
        continue
      for p in preds.get(cur, ()):
        if p in reachable and p not in lset:
          lset.add(p)
          work.append(p)
    loops_with_latch.append((header, latch, lset))

  return loops_with_latch, dom


def _count_stack_scratch(body: str) -> int:
  """Count a function's allocas except operand arrays of runtime helpers.

  `TinylambConcatN` takes its operands as a stack array by contract. Any other
  stack memory holds what registers should.
  """
  operands: set[str] = set()
  for args in _HELPER_CALL_ARGS_RE.findall(body):
    operands.update(_SSA_NAME_RE.findall(args))
  return sum(v not in operands for v in _ALLOCA_DEF_RE.findall(body))


def _count_hot_loop_volatile_loads(body: str) -> int:
  """Count `load volatile` in the non-cold blocks of a function's hot loops.

  They are exempt from the invariant-reload rule (volatile pins a load where
  only some rows need it), so they are reported on their own.
  """
  blocks = _split_basic_blocks(body)
  loops, _dom = _find_hot_loops(blocks)
  hot: set[int] = set().union(*(lset for _h, _l, lset in loops))
  return sum(
      bool(_LOAD_VOLATILE_RE.search(ln.split(";", 1)[0]))
      for idx in hot
      if not _COLD_LOOP_BB_RE.match(blocks[idx][0])
      for ln in blocks[idx][1]
  )


def _count_hot_loop_invariant_reloads(hdr: str, body: str) -> int:
  """Count loop-invariant loads from readonly/unwritten bases inside hot loops.

  Detects descriptor/column-pointer/literal reloads inside hot backedge loops
  (e.g. `gep %desc, <const>` + `load`) while skipping cold OOW/miss/slow blocks
  and ignoring loads whose base is written inside the loop or lacks a readonly
  root.
  """
  blocks = _split_basic_blocks(body)
  if not blocks:
    return 0
  lp = hdr.find("(")
  rp = hdr.rfind(")")
  param_str = hdr[lp + 1:rp] if (lp >= 0 and rp > lp) else ""
  readonly_roots: set[str] = set(_READONLY_PARAM_RE.findall(param_str))

  # Track constant-offset GEP chains and loads rooted in readonly params across
  # the whole function so we know which pointers cannot alias mutable state.
  gep_parent: dict[str, str] = {}
  load_src: dict[str, str] = {}
  for _lbl, lines in blocks:
    for ln in lines:
      gm = _GEP_CONST_RE.match(ln)
      if gm:
        gep_parent[gm.group(1)] = gm.group(2)
        continue
      lm = _LOAD_INST_RE.match(ln)
      if lm:
        load_src[lm.group(1)] = lm.group(2)

  def _root_ptr(var: str) -> str:
    seen: set[str] = set()
    cur = var
    while cur in gep_parent and cur not in seen:
      seen.add(cur)
      cur = gep_parent[cur]
    return cur

  def _is_readonly_chain(var: str) -> bool:
    seen: set[str] = set()
    cur = var
    while cur not in seen:
      seen.add(cur)
      r = _root_ptr(cur)
      if r in readonly_roots:
        return True
      if r in load_src:
        cur = load_src[r]
        continue
      break
    return False

  loops_with_latch, dom = _find_hot_loops(blocks)
  if not loops_with_latch:
    return 0
  loop_headers = {header for header, _latch, _lset in loops_with_latch}

  counted: set[tuple[int, str]] = set()
  for header, latch, lset in loops_with_latch:
    # Restrict to innermost hot loops (outer loops hold inner-loop preheaders
    # where LICM intentionally sinks conditional loads).
    if any(oh != header and oh in lset for oh in loop_headers):
      continue
    loop_defs: set[str] = set()
    written_roots: set[str] = set()
    has_ext_call = False
    for bidx in lset:
      lbl, lines = blocks[bidx]
      if _COLD_LOOP_BB_RE.match(lbl):
        continue
      for ln in lines:
        code = ln.split(";", 1)[0]
        dm = _SSA_DEF_RE.match(code)
        if dm:
          loop_defs.add(dm.group(1))
        sm = _STORE_PTR_RE.match(code)
        if sm:
          written_roots.add(_root_ptr(sm.group(1)))
        if _CALL_OR_INVOKE_RE.search(code) and "@llvm." not in code:
          has_ext_call = True
    if has_ext_call:
      continue

    latch_dom = dom.get(latch, set())
    for bidx in lset:
      # Only count loads that unconditionally execute every iteration
      # (dominating the loop latch), avoiding false positives on conditional
      # or guarded cold/validity paths.
      if bidx not in latch_dom:
        continue
      lbl, lines = blocks[bidx]
      if _COLD_LOOP_BB_RE.match(lbl):
        continue
      for ln in lines:
        lm = _LOAD_INST_RE.match(ln)
        if not lm:
          continue
        dst, ptr = lm.group(1), lm.group(2)
        root = _root_ptr(ptr)
        if root in loop_defs:
          continue
        if root in written_roots:
          continue
        # Require either the pointer itself is invariant (not in loop_defs) or
        # it is a constant-offset GEP of a loop-invariant base.
        if ptr in loop_defs and ptr not in gep_parent:
          continue
        if not _is_readonly_chain(ptr):
          continue
        counted.add((bidx, dst))
  return len(counted)


def _count_reduce_sel_scalar_fallback(tag: str, post_ir: str) -> int:
  """Detect `r.sel:` falling back to scalar `@tinylamb_reduce_stage_gen`."""
  if tag != "tinylamb_reduce_stage":
    return 0
  if _REDUCE_SLICE_HELPER_RE.search(post_ir):
    return 0
  hits = 0
  for fn_name, body in _iter_ir_functions(post_ir):
    base = _MANGLE_SUFFIX_RE.sub("", fn_name)
    if base not in ("tinylamb_reduce_stage", "tinylamb_reduce_stage_2l"):
      continue
    for lbl, lines in _split_basic_blocks(body):
      if lbl == "r.sel":
        if any(_REDUCE_SEL_GEN_CALL_RE.search(ln) for ln in lines):
          hits += 1
  return hits


def _classify_module_kind(tag: str) -> str:
  """Map a dump tag / kernel tag to a canonical module kind."""
  t = tag.strip()
  if t.startswith("tinylamb_reduce_stage"):
    return "reduce"
  if t.startswith("tinylamb_group_agg"):
    return "group_agg"
  if t.startswith("tinylamb_window"):
    return "window"
  if _HT_PROBE_KERNEL_TAG_RE.match(t) or t.startswith("tinylamb_ht_"):
    return "ht_probe"
  if t.startswith("tinylamb_scalar_stage"):
    return "scalar_stage"
  if t.startswith("tinylamb_enc_"):
    return "enc_codec"
  if t.startswith("tinylamb_encoded"):
    return "encoded"
  if t.startswith("tinylamb_sort"):
    return "sort"
  return "other"


def _count_dead_empty_loops(body: str) -> int:
  """Detect empty 1-block or 2-block induction-only loops (e.g. COUNT(*) bug).

  Flags loops whose blocks contain exclusively `phi`, `add`/`sub`, `icmp`, and
  `br` instructions (zero loads, stores, calls, or payload arithmetic) with a
  backedge branch.
  """
  blocks = _split_basic_blocks(body)
  if not blocks:
    return 0
  label_to_idx = {lbl: idx for idx, (lbl, _) in enumerate(blocks)}

  def _block_insts(lines: list[str]) -> list[str]:
    out: list[str] = []
    for ln in lines:
      s = ln.split(";", 1)[0].strip()
      if s:
        out.append(s)
    return out

  def _is_overhead_only(insts: list[str]) -> bool:
    return bool(insts) and all(_DEAD_LOOP_ALLOWED_OP_RE.match(s) for s in insts)

  dead = 0
  counted: set[int] = set()
  for idx, (lbl, lines) in enumerate(blocks):
    insts = _block_insts(lines)
    if not _is_overhead_only(insts):
      continue
    term = insts[-1]
    if not term.startswith("br "):
      continue
    targets = _BR_TARGET_RE.findall(term)
    has_phi = any("= phi " in s for s in insts)
    has_icmp = any("= icmp " in s for s in insts)
    # 1-block self-loop: `lbl` branches conditionally back to `lbl`.
    if lbl in targets and len(targets) >= 2 and has_phi and has_icmp:
      dead += 1
      counted.add(idx)
      continue
    # 2-block trivial loop: header `A` -> latch `B` -> `A` with overhead only.
    for tgt in targets:
      t_idx = label_to_idx.get(tgt)
      if t_idx is None or t_idx >= idx or t_idx in counted or idx in counted:
        continue
      if idx - t_idx != 1:
        continue
      hdr_insts = _block_insts(blocks[t_idx][1])
      if not _is_overhead_only(hdr_insts):
        continue
      hdr_targets = _BR_TARGET_RE.findall(hdr_insts[-1]) if hdr_insts[-1].startswith("br ") else []
      if lbl in hdr_targets and (
          has_phi or any("= phi " in s for s in hdr_insts)
      ) and (
          has_icmp or any("= icmp " in s for s in hdr_insts)
      ):
        dead += 1
        counted.add(t_idx)
        counted.add(idx)
        break
  return dead


def _may_loop(body: str) -> bool:
  """Return False only if `body` provably contains no loop.

  That takes an acyclic CFG with understood terminators and no call that could
  hide a loop in another function; anything else counts as looping.
  """
  if _NON_INTRINSIC_CALL_RE.search(body):
    return True
  blocks = _split_basic_blocks(body)
  succs: dict[str, list[str]] = {}
  for lbl, lines in blocks:
    code = [ln.split(";", 1)[0].strip() for ln in lines]
    insts = [ln for ln in code if ln]
    if not insts or not re.match(r"(?:ret|br|unreachable)\b", insts[-1]):
      return True
    succs[lbl] = _BR_TARGET_RE.findall(insts[-1])
  if not blocks or any(t not in succs for ts in succs.values() for t in ts):
    return True
  # Peel blocks whose successors are all peeled; a cycle never peels.
  peeled: set[str] = set()
  while len(peeled) < len(succs):
    ready = [
        b for b, ts in succs.items() if b not in peeled and peeled.issuperset(ts)
    ]
    if not ready:
      return True
    peeled.update(ready)
  return False


def _count_non_align_ptrtoint(body: str) -> int:
  """Count `ptrtoint` instructions in `body` that are NOT entry align checks.

  The `align 64` versioning prologue emits `ptrtoint ptr %p to i64` outside
  loops feeding only `or i64` -> `and i64 ..., 15|31|63`. Any `ptrtoint` inside
  a backedge loop or used for anything else (e.g. storing/passing pointer bits)
  is counted as non-alignment `ptrtoint`.
  """
  blocks = _split_basic_blocks(body)
  if not blocks:
    return 0
  label_to_idx = {lbl: idx for idx, (lbl, _) in enumerate(blocks)}
  in_loop: set[int] = set()
  for idx, (_lbl, lines) in enumerate(blocks):
    for ln in lines:
      if not ln.lstrip().startswith("br "):
        continue
      for tgt in _BR_TARGET_RE.findall(ln):
        t_idx = label_to_idx.get(tgt)
        if t_idx is not None and t_idx <= idx:
          in_loop.update(range(t_idx, idx + 1))

  non_align = 0
  for idx, (_lbl, lines) in enumerate(blocks):
    ptis: list[str] = []
    for ln in lines:
      pm = _PTRTOINT_ASSIGN_RE.match(ln)
      if pm:
        ptis.append(pm.group(1))
    if not ptis:
      continue
    if idx in in_loop:
      non_align += len(ptis)
      continue
    # Collect variables that only propagate alignment bits via `or` -> `and 15|31|63`.
    or_edges: dict[str, list[str]] = defaultdict(list)
    masked_vars: set[str] = set()
    all_lines = [ln.split(";", 1)[0].strip() for ln in lines if ln.split(";", 1)[0].strip()]
    for ln in all_lines:
      om = _ALIGN_OR_RE.match(ln)
      if om:
        dst, a, b = om.group(1), om.group(2), om.group(3)
        or_edges[a].append(dst)
        or_edges[b].append(dst)
        continue
      am = _ALIGN_AND_MASK_RE.match(ln)
      if am:
        masked_vars.add(am.group(2))

    def _is_align_only(var: str) -> bool:
      # Check every instruction in the entire function referencing `var`.
      tok_re = re.compile(rf"(?<![A-Za-z0-9_.$-]){re.escape(var)}(?![A-Za-z0-9_.$-])")
      stack = [var]
      seen: set[str] = set()
      reached_mask = False
      while stack:
        cur = stack.pop()
        if cur in seen:
          continue
        seen.add(cur)
        cur_re = re.compile(rf"(?<![A-Za-z0-9_.$-]){re.escape(cur)}(?![A-Za-z0-9_.$-])")
        for _bidx, (_blbl, blines) in enumerate(blocks):
          for bln in blines:
            s = bln.split(";", 1)[0].strip()
            if not s or not cur_re.search(s):
              continue
            # Skip defining instruction of `cur`.
            if s.startswith(f"{cur} ="):
              continue
            am = _ALIGN_AND_MASK_RE.match(s)
            if am and am.group(2) == cur:
              reached_mask = True
              continue
            om = _ALIGN_OR_RE.match(s)
            if om and (om.group(2) == cur or om.group(3) == cur):
              stack.append(om.group(1))
              continue
            return False
      return reached_mask and bool(tok_re)

    for v in ptis:
      if not _is_align_only(v):
        non_align += 1
  return non_align


def _empty_interpreted_heavy_stages() -> dict[str, Any]:
  return {
      "status": "unavailable",
      "count": None,
      "min_rows": INTERPRETED_HEAVY_STAGE_MIN_ROWS,
      "heavy_pipelines": 0,
      "ambiguous_pipelines": 0,
      "pipelines_without_rows": 0,
      "log_files_read": 0,
  }


def _parse_interpreted_heavy_stages_from_text(
    text: str,
) -> dict[str, int]:
  """Count >= 10K-row stages without per-stage Lamb JIT execution.

  Uses `jit_kernel_stages=` when emitted (exact `interpreted - jit_kernel`).
  For older logs lacking `jit_kernel_stages=`, only counts pipelines whose
  Lamb JIT batch counters are all zero; pipelines with non-zero JIT batch
  counters are reported under `ambiguous_pipelines` instead of guessing.
  """
  count = 0
  heavy_pipelines = 0
  ambiguous_pipelines = 0
  pipelines_without_rows = 0
  for m in _EXPLAIN_PIPELINE_LINE_RE.finditer(text):
    line = m.group(0)
    im = _EXPLAIN_INTERPRETED_STAGES_RE.search(line)
    if not im:
      continue
    interp = int(im.group(1))
    row_vals: list[int] = []
    row_vals.extend(int(rm.group(1)) for rm in _EXPLAIN_OBS_ROWS_RE.finditer(line))
    row_vals.extend(
        int(rm.group(1)) for rm in _EXPLAIN_STAGE_IO_ROWS_RE.finditer(line)
    )
    row_vals.extend(
        int(rm.group(1))
        for rm in _EXPLAIN_HT_PROBE_CPP_FB_ROWS_RE.finditer(line)
    )
    if not row_vals:
      pipelines_without_rows += 1
      continue
    max_rows = max(row_vals)
    if max_rows < INTERPRETED_HEAVY_STAGE_MIN_ROWS:
      continue
    heavy_pipelines += 1
    jm = _EXPLAIN_JIT_KERNEL_STAGES_RE.search(line)
    if jm:
      jit_stages = int(jm.group(1))
      count += max(0, interp - jit_stages)
      continue
    jit_batches = sum(
        int(bm.group(1)) for bm in _EXPLAIN_ANY_LAMB_JIT_BATCHES_RE.finditer(line)
    ) + sum(
        int(bm.group(1)) for bm in _EXPLAIN_FUSED_EXEC_BATCHES_RE.finditer(line)
    )
    if jit_batches == 0:
      count += interp
    else:
      ambiguous_pipelines += 1
  return {
      "count": count,
      "heavy_pipelines": heavy_pipelines,
      "ambiguous_pipelines": ambiguous_pipelines,
      "pipelines_without_rows": pipelines_without_rows,
  }


def _parse_interpreted_heavy_stages_from_paths(
    paths: Iterable[Path],
) -> dict[str, Any]:
  out = _empty_interpreted_heavy_stages()
  total_count = 0
  files_read = 0
  for p in sorted(set(paths)):
    if not p.is_file():
      continue
    files_read += 1
    text = p.read_text(encoding="utf-8", errors="replace")
    parsed = _parse_interpreted_heavy_stages_from_text(text)
    total_count += parsed["count"]
    out["heavy_pipelines"] += parsed["heavy_pipelines"]
    out["ambiguous_pipelines"] += parsed["ambiguous_pipelines"]
    out["pipelines_without_rows"] += parsed["pipelines_without_rows"]
  out["log_files_read"] = files_read
  if files_read > 0:
    out["status"] = "available"
    out["count"] = total_count
  return out


def parse_explain_materialization_boundaries(
    explain_paths: Iterable[Path],
) -> dict[str, Any]:
  """Parse EXPLAIN [ANALYZE] logs for materialization boundaries per pipeline."""
  pipelines = 0
  boundaries = 0
  fused_reduce_stages = 0
  ht_probe_llvm_rows = 0
  ht_probe_cpp_fallback_rows = 0
  fanout_groups = 0
  fanout_branches = 0
  morsel_refill_flushes = 0
  morsel_refill_tiles_coalesced = 0
  partition_chains_wired = 0
  partition_chain_partitions = 0
  lamb_fused_jit_batches = 0
  lamb_select_jit_batches = 0
  lamb_encoded_jit_batches = 0
  lamb_project_jit_batches = 0
  lamb_group_jit_batches = 0
  fused_filter_reduce_batches = 0
  selection_compactions = 0
  jit_compiles = 0
  jit_compile_ms = 0.0
  jit_compile_ms_seen = False
  heavy_stage_info = _empty_interpreted_heavy_stages()
  heavy_stage_count = 0
  files_read = 0
  for p in sorted(set(explain_paths)):
    if not p.is_file():
      continue
    files_read += 1
    text = p.read_text(encoding="utf-8", errors="replace")
    parsed_heavy = _parse_interpreted_heavy_stages_from_text(text)
    heavy_stage_count += parsed_heavy["count"]
    heavy_stage_info["heavy_pipelines"] += parsed_heavy["heavy_pipelines"]
    heavy_stage_info["ambiguous_pipelines"] += parsed_heavy[
        "ambiguous_pipelines"
    ]
    heavy_stage_info["pipelines_without_rows"] += parsed_heavy[
        "pipelines_without_rows"
    ]
    ht_probe_llvm_rows += sum(
        int(m.group(1)) for m in _EXPLAIN_HT_PROBE_LLVM_ROWS_RE.finditer(text)
    )
    ht_probe_cpp_fallback_rows += sum(
        int(m.group(1)) for m in _EXPLAIN_HT_PROBE_CPP_FB_ROWS_RE.finditer(text)
    )
    fanout_groups += sum(
        int(m.group(1)) for m in _EXPLAIN_FANOUT_GROUPS_RE.finditer(text)
    )
    fanout_branches += sum(
        int(m.group(1)) for m in _EXPLAIN_FANOUT_BRANCHES_RE.finditer(text)
    )
    for mm in _EXPLAIN_MORSEL_REFILLS_RE.finditer(text):
      morsel_refill_flushes += int(mm.group(1))
      morsel_refill_tiles_coalesced += int(mm.group(2))
    for pm in _EXPLAIN_PARTITION_CHAINS_RE.finditer(text):
      partition_chains_wired += int(pm.group(1))
      partition_chain_partitions += int(pm.group(2))
    lamb_fused_jit_batches += sum(
        int(m.group(1)) for m in _EXPLAIN_LAMB_FUSED_BATCHES_RE.finditer(text)
    )
    lamb_select_jit_batches += sum(
        int(m.group(1)) for m in _EXPLAIN_LAMB_SELECT_BATCHES_RE.finditer(text)
    )
    lamb_encoded_jit_batches += sum(
        int(m.group(1)) for m in _EXPLAIN_LAMB_ENCODED_BATCHES_RE.finditer(text)
    )
    selection_compactions += sum(
        int(m.group(1)) for m in _EXPLAIN_SEL_COMPACT_RE.finditer(text)
    )
    lamb_project_jit_batches += sum(
        int(m.group(1)) for m in _EXPLAIN_LAMB_PROJECT_BATCHES_RE.finditer(text)
    )
    lamb_group_jit_batches += sum(
        int(m.group(1)) for m in _EXPLAIN_LAMB_GROUP_BATCHES_RE.finditer(text)
    )
    fused_filter_reduce_batches += sum(
        int(m.group(1))
        for m in _EXPLAIN_FUSED_FILTER_REDUCE_RE.finditer(text)
    )
    jit_compiles += sum(
        int(m.group(1)) for m in _EXPLAIN_JIT_COMPILES_RE.finditer(text)
    )
    for jm in _EXPLAIN_JIT_COMPILE_MS_RE.finditer(text):
      jit_compile_ms_seen = True
      jit_compile_ms += float(jm.group(1))
    rt_matches = list(_EXPLAIN_RUNTIME_PIPELINE_LINE_RE.finditer(text))
    if rt_matches:
      for m in rt_matches:
        stage_part, metrics_part = m.group(1), m.group(2)
        stage_kinds = _EXPLAIN_STAGE_HDR_RE.findall(stage_part)
        if not stage_kinds:
          continue
        pipelines += len(stage_kinds)
        blocking_sinks = sum(
            1 for k in stage_kinds if k.strip() in _EXPLAIN_BLOCKING_SINK_KINDS
        )
        explicit_mat = len(_EXPLAIN_EXPLICIT_MAT_RE.findall(stage_part))
        fr_m = _EXPLAIN_FUSED_REDUCE_RE.search(metrics_part)
        fused = int(fr_m.group(1)) if fr_m else 0
        fused_reduce_stages += fused
        sc_m = _EXPLAIN_SEL_COMPACT_RE.search(metrics_part)
        sel_compact = int(sc_m.group(1)) if sc_m else 0
        boundaries += (
            max(0, blocking_sinks - fused)
            + explicit_mat
            + (1 if sel_compact > 0 else 0)
        )
    else:
      pipelines += len(_EXPLAIN_PIPELINE_RE.findall(text))
      boundaries += len(_EXPLAIN_MAT_BOUND_RE.findall(text))
  if files_read > 0:
    heavy_stage_info["status"] = "available"
    heavy_stage_info["count"] = heavy_stage_count
    heavy_stage_info["log_files_read"] = files_read
  ratio = round(boundaries / pipelines, 4) if pipelines > 0 else None
  return {
      "files_read": files_read,
      "pipelines": pipelines,
      "materialization_boundaries": boundaries,
      "fused_reduce_stages": fused_reduce_stages,
      "materialization_boundaries_per_pipeline": ratio,
      "ht_probe_llvm_rows": ht_probe_llvm_rows,
      "ht_probe_cpp_fallback_rows": ht_probe_cpp_fallback_rows,
      "fanout_groups": fanout_groups,
      "fanout_branches": fanout_branches,
      "morsel_refill_flushes": morsel_refill_flushes,
      "morsel_refill_tiles_coalesced": morsel_refill_tiles_coalesced,
      "partition_chains_wired": partition_chains_wired,
      "partition_chain_partitions": partition_chain_partitions,
      "lamb_fused_jit_batches": lamb_fused_jit_batches,
      "lamb_select_jit_batches": lamb_select_jit_batches,
      "lamb_encoded_jit_batches": lamb_encoded_jit_batches,
      "lamb_project_jit_batches": lamb_project_jit_batches,
      "lamb_group_jit_batches": lamb_group_jit_batches,
      "fused_filter_reduce_batches": fused_filter_reduce_batches,
      "selection_compactions": selection_compactions,
      "jit_compiles": jit_compiles,
      "jit_compile_ms": round(jit_compile_ms, 4),
      "jit_compile_ms_seen": jit_compile_ms_seen,
      "interpreted_heavy_stages": heavy_stage_info,
  }


def _exported_fn_headers(ir: str) -> dict[str, str]:
  """Return `{fn_name: define_header}` for exported (non-internal/private) fns."""
  out: dict[str, str] = {}
  for m in _DEFINE_FN_RE.finditer(ir):
    hdr = m.group(1)
    if re.search(r"\b(?:internal|private)\b", hdr):
      continue
    name = m.group(2) or m.group(3)
    out[name] = hdr
  return out


def _count_forbidden_fmf(ir: str) -> int:
  count = len(_FMF_ATTR_RE.findall(ir)) + len(_LLVM_FMA_RE.findall(ir))
  for m in _FMF_INST_RE.finditer(ir):
    flags = m.group(1).split()
    if any(f in _FORBIDDEN_FMF for f in flags):
      count += 1
  return count


def _count_null_rmw_in_fn(body: str) -> int:
  """Count output null-bitmap RMW sites inside a non-group_agg hot function.

  Detects both the legacy `nb.z` / `vn.z` / `vn.hi` basic-block labels and
  structural `load i8/i32/i64` + `store i8/i32/i64` to the same
  `lshr ..., 3|5|6`-indexed `getelementptr` pointer (so renaming labels or
  narrowing bitmap elements cannot bypass the gate).
  """
  label_hits = len(_NULL_RMW_LABEL_RE.findall(body))
  lshr_vars = set(_LSHR6_RE.findall(body)) | set(_LSHR_BM_RE.findall(body))
  if not lshr_vars:
    return label_hits
  word_ptrs: set[str] = set()
  for dst, _base, idx in _GEP_I64_RE.findall(body):
    if idx in lshr_vars:
      word_ptrs.add(dst)
  for dst, _base, idx in _GEP_BM_RE.findall(body):
    if idx in lshr_vars:
      word_ptrs.add(dst)
  if not word_ptrs:
    return label_hits
  loaded = set(_LOAD_I64_RE.findall(body)) | set(_LOAD_BM_RE.findall(body))
  stored = set(_STORE_I64_RE.findall(body)) | set(_STORE_BM_RE.findall(body))
  struct_hits = len(word_ptrs & loaded & stored)
  return max(label_hits, struct_hits)


def _count_deref(ir: str) -> tuple[int, int, int]:
  """Return `(param_attrs, assume_bundles, load_md)` dereferenceable counts."""
  return (
      len(_DEREF_PARAM_RE.findall(ir)),
      len(_DEREF_ASSUME_RE.findall(ir)),
      len(_DEREF_MD_RE.findall(ir)),
  )


def _has_vector_type(ir: str) -> bool:
  for m in _VEC_TYPE_RE.finditer(ir):
    if int(m.group(1)) >= 2:
      return True
  return False


def parse_ir_module(
    tag: str,
    post_ir: str,
    pre_ir: str | None = None,
) -> dict[str, Any]:
  """Parse a single `.ll` (and optional `.pre.ll`) module into metric counts."""
  is_group_agg = "group_agg" in tag
  post_vec = _has_vector_type(post_ir)
  pre_vec = _has_vector_type(pre_ir) if pre_ir is not None else False

  fmf_post = _count_forbidden_fmf(post_ir)
  fmf_pre = _count_forbidden_fmf(pre_ir) if pre_ir is not None else 0

  inttoptr_post = len(_INTTOPTR_RE.findall(post_ir))
  inttoptr_pre = len(_INTTOPTR_RE.findall(pre_ir)) if pre_ir is not None else 0

  bm_scan_labels = len(_BM_SCAN_LABEL_RE.findall(post_ir))
  bm_scan_b = len(_BM_SCAN_B_RE.findall(post_ir))
  bm_scan_pre = len(_BM_SCAN_LABEL_RE.findall(pre_ir)) if pre_ir is not None else 0

  # Per jit-core contract (#18.2), group_agg `state_buf` `non_empty_bit`
  # updates are aggregate-state RMW, not output null-bitmap RMW.
  null_rmw_hot = 0
  hot_alloca_post = 0
  hot_loop_volatile_loads = 0
  stack_scratch = 0
  hot_calls_post = 0
  hot_loop_invariant_reloads = 0
  not_null_memset_count = 0
  has_hot_proj_loop = bool(
      _HOT_PROJ_LOOP_RE.search(post_ir)
      or (pre_ir is not None and _HOT_PROJ_LOOP_RE.search(pre_ir))
  )
  ht_probe_fns = 0
  ht_probe_stage_fns = 0
  ht_probe_prefetch_req_fns = 0
  ht_probe_prefetch_fns = 0
  ht_probe_helper_calls = 0
  encoded_read_fns = 0
  window_stage_fns = 0
  sort_stage_fns = 0
  defined_fns = 0
  cold_preserve_most_helpers = 0
  attr_groups = _parse_attr_group_bodies(post_ir)
  parsed_fns = list(_iter_ir_functions_with_header(post_ir))
  cold_preserve_most_fn_names = {
      fn_name
      for fn_name, hdr, _body in parsed_fns
      if _is_cold_preserve_most_helper(hdr, attr_groups)
  }
  dead_empty_loops = 0
  dead_empty_loop_fns: list[str] = []
  non_align_ptrtoint = 0
  non_align_ptrtoint_fns: list[str] = []
  bc_calls_pre = (
      len(_BC_HELPER_CALL_RE.findall(pre_ir)) if pre_ir is not None else 0
  )
  bc_calls_post = 0
  bc_unlined_fns: list[str] = []
  for fn_name, _hdr, body in parsed_fns:
    defined_fns += 1
    if fn_name in cold_preserve_most_fn_names:
      cold_preserve_most_helpers += 1
    # `_warm` / `_gen` kernels loop over rows too, so no suffix is exempt.
    hot_loop_volatile_loads += _count_hot_loop_volatile_loads(body)
    stack_scratch += _count_stack_scratch(body)
    fn_dead_loops = _count_dead_empty_loops(body)
    if fn_dead_loops > 0:
      dead_empty_loops += fn_dead_loops
      dead_empty_loop_fns.append(fn_name)
    fn_non_align_pti = _count_non_align_ptrtoint(body)
    if fn_non_align_pti > 0:
      non_align_ptrtoint += fn_non_align_pti
      non_align_ptrtoint_fns.append(fn_name)
    fn_bc_calls = len(_BC_HELPER_CALL_RE.findall(body))
    if fn_bc_calls > 0:
      bc_calls_post += fn_bc_calls
      bc_unlined_fns.append(fn_name)
    base_name = _MANGLE_SUFFIX_RE.sub("", fn_name)
    if _HT_PROBE_FN_RE.match(base_name):
      ht_probe_fns += 1
      if _HT_PROBE_STAGE_FN_RE.match(base_name):
        ht_probe_stage_fns += 1
      if _HT_PROBE_PREFETCH_REQ_RE.match(base_name):
        ht_probe_prefetch_req_fns += 1
        ht_probe_prefetch_fns += int(bool(_PREFETCH_CALL_RE.search(body)))
      ht_probe_helper_calls += _count_disallowed_ht_probe_calls(
          body, cold_preserve_most_fn_names
      )
    if _ENCODED_READ_FN_RE.match(base_name):
      encoded_read_fns += 1
    if _WINDOW_STAGE_FN_RE.match(base_name):
      window_stage_fns += 1
    if _SORT_STAGE_FN_RE.match(base_name):
      sort_stage_fns += 1
  module_kind = _classify_module_kind(tag)
  has_alias_scope = bool(_ALIAS_SCOPE_MD_RE.search(post_ir))
  # Strip `target datalayout` (always contains `i128:128`) before checking
  # whether the module actually uses NUMERIC helpers or i128 values.
  body_no_target = _TARGET_DECL_LINE_RE.sub("", post_ir)
  is_numeric_module = bool(_NUMERIC_IR_RE.search(body_no_target))
  scalar_stage_non_align_ptrtoint = (
      non_align_ptrtoint
      if module_kind == "scalar_stage" and not is_numeric_module
      else 0
  )
  scalar_stage_non_align_ptrtoint_fns = (
      non_align_ptrtoint_fns
      if module_kind == "scalar_stage" and not is_numeric_module
      else []
  )
  scalar_stage_numeric_ptrtoint = (
      non_align_ptrtoint
      if module_kind == "scalar_stage" and is_numeric_module
      else 0
  )
  is_encoded_read_module = (
      tag == "tinylamb_encoded_stage" or encoded_read_fns > 0
  )
  is_window_stage_module = (
      module_kind == "window" or window_stage_fns > 0
  )
  is_sort_stage_module = tag == "tinylamb_sort_stage" or sort_stage_fns > 0
  narrow_lane_vecs = sum(
      1 for m in _NARROW_VEC_RE.finditer(post_ir) if int(m.group(1)) >= 8
  )
  for fn_name, hdr, body in _iter_ir_functions_with_header(post_ir):
    if is_hot_function(fn_name):
      hot_alloca_post += len(_ALLOCA_RE.findall(body))
      hot_calls_post += len(_CALL_OR_INVOKE_RE.findall(body))
      hot_loop_invariant_reloads += _count_hot_loop_invariant_reloads(hdr, body)
      if not is_group_agg:
        null_rmw_hot += _count_null_rmw_in_fn(body)
      if tag == "tinylamb_scalar_stage" and has_hot_proj_loop:
        not_null_memset_count += len(_LLVM_MEMSET_RE.findall(body))

  no_licm_md = max(
      len(_NO_LICM_MD_RE.findall(post_ir)),
      len(_NO_LICM_MD_RE.findall(pre_ir)) if pre_ir is not None else 0,
  )
  no_licm_attr = max(
      len(_NO_LICM_ATTR_RE.findall(post_ir)),
      len(_NO_LICM_ATTR_RE.findall(pre_ir)) if pre_ir is not None else 0,
  )
  no_licm_fn_count = max(no_licm_md, no_licm_attr)
  reduce_sel_scalar_fallback = _count_reduce_sel_scalar_fallback(tag, post_ir)

  nonnull_drop = 0
  align_drop = 0
  range_md_drop = 0
  exp_fn_attr_drops = 0
  if pre_ir is not None:
    pre_hdrs = _exported_fn_headers(pre_ir)
    post_hdrs = _exported_fn_headers(post_ir)
    for fn_name, pre_hdr in pre_hdrs.items():
      post_hdr = post_hdrs.get(fn_name)
      if post_hdr is None:
        continue
      nonnull_drop += max(
          0,
          len(_NONNULL_ATTR_RE.findall(pre_hdr))
          - len(_NONNULL_ATTR_RE.findall(post_hdr)),
      )
      align_drop += max(
          0,
          len(_ALIGN_ATTR_RE.findall(pre_hdr))
          - len(_ALIGN_ATTR_RE.findall(post_hdr)),
      )
    range_md_drop = max(
        0,
        len(_RANGE_MD_RE.findall(pre_ir)) - len(_RANGE_MD_RE.findall(post_ir)),
    )
    exp_fn_attr_drops = nonnull_drop + align_drop + range_md_drop

  post_dp, post_da, post_dm = _count_deref(post_ir)
  post_deref_total = post_dp + post_da + post_dm
  if pre_ir is not None:
    pre_dp, pre_da, pre_dm = _count_deref(pre_ir)
    # Avoid double-counting when a module carries both inner-fn param attrs and
    # mirrored `llvm.assume` / `!dereferenceable` metadata before inlining.
    pre_deref_eff = max(pre_dp, pre_da + pre_dm)
    deref_drop = max(0, pre_deref_eff - post_deref_total)
    deref_dropped_module = int(pre_deref_eff > 0 and post_deref_total == 0)
  else:
    pre_deref_eff = 0
    deref_drop = 0
    deref_dropped_module = 0

  has_avx512f = False
  for fm in _TARGET_FEATURES_RE.finditer(post_ir):
    feats = {f.strip() for f in fm.group(1).split(",")}
    if "+avx512f" in feats:
      has_avx512f = True
      break
  cpu_m = _TARGET_CPU_RE.search(post_ir)
  target_cpu = cpu_m.group(1) if cpu_m else ""

  return {
      "tag": tag,
      "has_pre": pre_ir is not None,
      "pre_vec": pre_vec,
      "post_vec": post_vec,
      "fmf_pre": fmf_pre,
      "fmf_post": fmf_post,
      "inttoptr_pre": inttoptr_pre,
      "inttoptr_post": inttoptr_post,
      "ptrtoint_pre": len(_PTRTOINT_RE.findall(pre_ir)) if pre_ir is not None else 0,
      "ptrtoint_post": len(_PTRTOINT_RE.findall(post_ir)),
      "alloca_post": len(_ALLOCA_RE.findall(post_ir)),
      "hot_alloca_post": hot_alloca_post,
      "hot_loop_volatile_loads": hot_loop_volatile_loads,
      "stack_scratch": stack_scratch,
      "hot_calls_post": hot_calls_post,
      "zero_call_unvec_scalar_stage": int(
          tag == "tinylamb_scalar_stage" and not post_vec and hot_calls_post == 0
      ),
      "with_overflow_post": len(_WITH_OVF_RE.findall(post_ir)),
      "masked_io_post": len(_MASKED_IO_RE.findall(post_ir)),
      "compressstore_post": len(_COMPRESSSTORE_RE.findall(post_ir)),
      "bm_scan_pre": bm_scan_pre,
      "bm_scan_labels": bm_scan_labels,
      "bm_scan_b": bm_scan_b,
      "null_rmw_hot": null_rmw_hot,
      "deref_pre": pre_deref_eff,
      "deref_post": post_deref_total,
      "deref_drop": deref_drop,
      "deref_dropped_module": deref_dropped_module,
      "nonnull_drop": nonnull_drop,
      "align_drop": align_drop,
      "range_md_drop": range_md_drop,
      "exp_fn_attr_drops": exp_fn_attr_drops,
      "has_const_div_ir": bool(
          _CONST_DIV_IR_RE.search(post_ir)
          or (pre_ir is not None and _CONST_DIV_IR_RE.search(pre_ir))
      ),
      "has_stage_opt_candidate": _has_stage_opt_candidate(
          pre_ir if pre_ir is not None else post_ir
      ),
      "has_avx512f": has_avx512f,
      "target_cpu": target_cpu,
      "no_licm_fn_count": no_licm_fn_count,
      "hot_loop_invariant_reloads": hot_loop_invariant_reloads,
      "not_null_memset_count": not_null_memset_count,
      "reduce_sel_scalar_fallback": reduce_sel_scalar_fallback,
      "ht_probe_fns": ht_probe_fns,
      "ht_probe_stage_fns": ht_probe_stage_fns,
      "ht_probe_prefetch_req_fns": ht_probe_prefetch_req_fns,
      "ht_probe_prefetch_fns": ht_probe_prefetch_fns,
      "ht_probe_helper_calls": ht_probe_helper_calls,
      "encoded_read_fns": encoded_read_fns,
      "is_encoded_read_module": is_encoded_read_module,
      "window_stage_fns": window_stage_fns,
      "is_window_stage_module": is_window_stage_module,
      "sort_stage_fns": sort_stage_fns,
      "is_sort_stage_module": is_sort_stage_module,
      "narrow_lane_vecs": narrow_lane_vecs,
      "module_kind": module_kind,
      "defined_fns": defined_fns,
      "cold_preserve_most_helpers": cold_preserve_most_helpers,
      "dead_empty_loops": dead_empty_loops,
      "dead_empty_loop_fns": dead_empty_loop_fns,
      "has_alias_scope": has_alias_scope,
      "is_numeric_module": is_numeric_module,
      "scalar_stage_non_align_ptrtoint": scalar_stage_non_align_ptrtoint,
      "scalar_stage_non_align_ptrtoint_fns": scalar_stage_non_align_ptrtoint_fns,
      "scalar_stage_numeric_ptrtoint": scalar_stage_numeric_ptrtoint,
      "bc_calls_pre": bc_calls_pre,
      "bc_calls_post": bc_calls_post,
      "bc_unlined_fns": bc_unlined_fns,
  }


def parse_objdump_text(disasm: str) -> dict[str, Any]:
  """Parse `llvm-objdump -d -r` output for a single `.o` file."""
  cur_section = ""
  cur_fn: str | None = None
  ltext_sections: set[str] = set()
  fn_stats: dict[str, dict[str, Any]] = {}
  prev_was_movabs = False
  movabs_total = 0
  movabs_relocs = 0
  abs64_relocs = 0
  idiv_total = 0
  udiv_total = 0
  vpcompress_total = 0
  zmm_insns = 0
  ymm_insns = 0
  neon_insns = 0
  fn_asm: dict[str, list[str]] = defaultdict(list)

  for line in disasm.splitlines():
    sm = _SECTION_HDR_RE.match(line)
    if sm:
      cur_section = sm.group(1)
      cur_fn = None
      prev_was_movabs = False
      if cur_section == ".ltext" or cur_section.startswith(".ltext."):
        ltext_sections.add(cur_section)
      continue

    fm = _OBJ_FN_RE.match(line)
    if fm:
      cur_fn = fm.group(1)
      prev_was_movabs = False
      fn_stats.setdefault(cur_fn, {
          "name": cur_fn,
          "section": cur_section,
          "hot": is_hot_function(cur_fn),
          "insns": 0,
          "rsp_refs": 0,
          "idiv": 0,
          "vpcompress": 0,
          "zmm": 0,
          "ymm": 0,
      })
      continue

    rm = _OBJ_RELOC_RE.match(line)
    if rm:
      rtype = rm.group(1)
      if rtype in ("R_X86_64_64", "R_AARCH64_ABS64"):
        abs64_relocs += 1
        if prev_was_movabs:
          movabs_relocs += 1
      elif prev_was_movabs:
        movabs_relocs += 1
      continue

    im = _OBJ_INSN_RE.match(line)
    if im and cur_fn is not None:
      mnem = im.group(1).lower()
      ops = im.group(2) or ""
      # Strip trailing objdump `# ...` comment when scanning operands.
      ops_clean = ops.split("#", 1)[0].strip()
      st = fn_stats[cur_fn]
      st["insns"] += 1
      if _RSP_MEM_RE.search(ops_clean):
        st["rsp_refs"] += 1
      if _IDIV_RE.match(mnem):
        st["idiv"] += 1
        idiv_total += 1
      elif _UDIV_RE.match(mnem):
        udiv_total += 1
      if _VPCOMPRESS_RE.match(mnem):
        st["vpcompress"] += 1
        vpcompress_total += 1
      if _ZMM_RE.search(ops_clean):
        st["zmm"] += 1
        zmm_insns += 1
      elif _YMM_RE.search(ops_clean):
        st["ymm"] += 1
        ymm_insns += 1
      elif _NEON_VEC_RE.search(ops_clean):
        neon_insns += 1
      if _MOVABS_RE.match(mnem):
        movabs_total += 1
        prev_was_movabs = True
      else:
        prev_was_movabs = False
      # Keep clean AT&T instruction text for optional llvm-mca (skip calls/rets/labels).
      if mnem not in ("callq", "call", "retq", "ret", "endbr64", "ud2"):
        fn_asm[cur_fn].append(f"{mnem} {ops_clean}".strip())
    elif line.strip():
      prev_was_movabs = False

  # Exclude `_warm`/`_gen` functions as cold only when a non-cold hot
  # function coexists in the same object file. When a `_warm` or `_gen`
  # function has no coexisting hot peer (e.g. `tinylamb_scalar_stage_warm` in
  # `tinylamb_scalar_stage_dense_scalar-*.o`, or `tinylamb_group_agg_exec_gen`
  # in `tinylamb_group_agg-*.o`), keep it hot so it counts toward
  # `hot_rsp_ratio`, `worst_hot_fns_non_tier_d`, `--max-per-fn-rsp`, and
  # `--strict-per-fn-rsp`.
  if not any(s["hot"] and s["insns"] > 0 for s in fn_stats.values()):
    for s in fn_stats.values():
      if _is_solo_promotable_function(s["name"]):
        s["hot"] = True

  hot_insns = sum(s["insns"] for s in fn_stats.values() if s["hot"])
  hot_rsp = sum(s["rsp_refs"] for s in fn_stats.values() if s["hot"])
  total_insns = sum(s["insns"] for s in fn_stats.values())
  has_simd = (zmm_insns + ymm_insns + neon_insns) > 0

  return {
      "has_ltext": bool(ltext_sections),
      "ltext_sections": sorted(ltext_sections),
      "total_insns": total_insns,
      "hot_insns": hot_insns,
      "hot_rsp_refs": hot_rsp,
      "movabs_total": movabs_total,
      "movabs_relocs": movabs_relocs,
      "abs64_relocs": abs64_relocs,
      "idiv": idiv_total,
      "udiv": udiv_total,
      "vpcompress": vpcompress_total,
      "zmm_insns": zmm_insns,
      "ymm_insns": ymm_insns,
      "neon_insns": neon_insns,
      "has_simd": has_simd,
      "functions": list(fn_stats.values()),
      "_fn_asm": dict(fn_asm),
  }


def _run_objdump(objdump_bin: str, obj_path: Path) -> str:
  proc = subprocess.run(
      [objdump_bin, "-d", "-r", str(obj_path)],
      capture_output=True,
      text=True,
      check=True,
      timeout=30,
  )
  return proc.stdout


def _run_mca_summary(
    mca_bin: str, asm_lines: list[str], mcpu: str
) -> dict[str, Any] | None:
  """Run `llvm-mca` on a function's straight-line/filtered asm (best-effort)."""
  # Strip RIP-relative/symbolic branch targets that llvm-mca can't assemble.
  filtered = [
      ln for ln in asm_lines
      if not re.match(r"^(?:j[a-z]+|loop\w*)\b", ln) and "<" not in ln
  ]
  if not filtered:
    return None
  cmd = [mca_bin, "--all-views=false", "--summary-view"]
  if mcpu:
    cmd.append(f"-mcpu={mcpu}")
  try:
    proc = subprocess.run(
        cmd,
        input="\n".join(filtered[:500]) + "\n",
        capture_output=True,
        text=True,
        timeout=15,
    )
  except (OSError, subprocess.TimeoutExpired):
    return None
  if proc.returncode != 0:
    return None
  out: dict[str, Any] = {}
  for key, pat in (
      ("instructions", r"Instructions:\s+(\d+)"),
      ("total_cycles", r"Total Cycles:\s+(\d+)"),
      ("total_uops", r"Total uOps:\s+(\d+)"),
      ("ipc", r"IPC:\s+([0-9.]+)"),
      ("block_rthroughput", r"Block RThroughput:\s+([0-9.]+)"),
  ):
    m = re.search(pat, proc.stdout)
    if m:
      val = m.group(1)
      out[key] = float(val) if "." in val else int(val)
  return out or None


# ---------------------------------------------------------------------------
# JIT stats JSON / JSONL parsing
# ---------------------------------------------------------------------------


def _percentile(vals: list[float], pct: float) -> float:
  if not vals:
    return 0.0
  s = sorted(vals)
  if len(s) == 1:
    return s[0]
  idx = (pct / 100.0) * (len(s) - 1)
  lo = int(math.floor(idx))
  hi = int(math.ceil(idx))
  frac = idx - lo
  return s[lo] * (1.0 - frac) + s[hi] * frac


def _summarize_compile_ms(records: list[dict[str, Any]]) -> dict[str, Any]:
  by_stage: dict[str, list[float]] = {k: [] for k in COMPILE_STAGES}
  for rec in records:
    cu = rec.get("compile_us")
    if not isinstance(cu, dict):
      continue
    stage_sum = 0.0
    for k in COMPILE_STAGES[:-1]:
      v = float(cu.get(k, 0.0)) / 1000.0
      by_stage[k].append(v)
      stage_sum += v
    tot = float(cu["total"]) / 1000.0 if "total" in cu else stage_sum
    by_stage["total"].append(tot)
  total_sum = sum(by_stage["total"])
  out: dict[str, Any] = {"count": len(by_stage["total"]), "stages_ms": {}}
  for k in COMPILE_STAGES:
    vs = by_stage[k]
    s = sum(vs)
    out["stages_ms"][k] = {
        "sum": round(s, 4),
        "mean": round(s / len(vs), 4) if vs else 0.0,
        "p50": round(_percentile(vs, 50.0), 4),
        "p90": round(_percentile(vs, 90.0), 4),
        "max": round(max(vs), 4) if vs else 0.0,
        "pct_of_total": round(100.0 * s / total_sum, 2) if total_sum > 0 else 0.0,
    }
  return out


def _load_jit_stats_full(
    paths: Iterable[Path],
) -> tuple[dict[str, Any], dict[str, set[str]], dict[str, int]]:
  """Load `jit_stats*.json[l]` files, returning `(summary, tiers_by_name, rows_by_name)`."""
  files_read = 0
  # Merge duplicate kernel entries (same (file_or_pid, name)) by summing.
  merged_by_key: dict[tuple[str, str], dict[str, Any]] = {}
  kernels: list[dict[str, Any]] = []
  tiers_by_name: dict[str, set[str]] = defaultdict(set)
  rows_by_name: dict[str, int] = defaultdict(int)
  stage_opt_totals: Counter[str] = Counter()
  stage_opt_present = False
  mat_boundaries_total = 0
  pipelines_total = 0

  def _merge_extra_obj(obj: dict[str, Any]) -> None:
    nonlocal stage_opt_present, mat_boundaries_total, pipelines_total
    so = obj.get("stage_opt")
    if isinstance(so, dict):
      stage_opt_present = True
      for sk, sv in so.items():
        if isinstance(sv, (int, float)):
          stage_opt_totals[sk] += int(sv)
    if "materialization_boundaries" in obj:
      mat_boundaries_total += int(obj.get("materialization_boundaries", 0))
    if "pipelines" in obj:
      pipelines_total += int(obj.get("pipelines", 0))

  def _add_kernel(rec: Any, source_id: str, outer_pid: Any = None) -> None:
    if not isinstance(rec, dict):
      return
    name = str(rec.get("name", ""))
    if not name:
      kernels.append(dict(rec))
      return
    raw_rec_tier = str(rec.get("tier") or "").strip()
    if raw_rec_tier:
      tiers_by_name[name].add(raw_rec_tier.upper())
    elif int(rec.get("compiled", 0)) > 0:
      tiers_by_name[name].add("UNKNOWN")
    rows_by_name[name] += int(rec.get("rows", 0))
    pid = rec.get("pid") if rec.get("pid") is not None else outer_pid
    key = (f"pid:{pid}" if pid is not None else f"file:{source_id}", name)
    prev = merged_by_key.get(key)
    if prev is None:
      copy = dict(rec)
      if isinstance(rec.get("compile_us"), dict):
        copy["compile_us"] = dict(rec["compile_us"])
      merged_by_key[key] = copy
      kernels.append(copy)
      return
    prev["compiled"] = int(prev.get("compiled", 0)) + int(rec.get("compiled", 0))
    prev["executed"] = int(prev.get("executed", 0)) + int(rec.get("executed", 0))
    if "rows" in rec or "rows" in prev:
      prev["rows"] = int(prev.get("rows", 0)) + int(rec.get("rows", 0))
    if not prev.get("tag") and rec.get("tag"):
      prev["tag"] = rec["tag"]
    if not prev.get("tier") and rec.get("tier"):
      prev["tier"] = rec["tier"]
    cu = rec.get("compile_us")
    if isinstance(cu, dict):
      pcu = prev.get("compile_us")
      if not isinstance(pcu, dict):
        prev["compile_us"] = dict(cu)
      else:
        for sk, sv in cu.items():
          pcu[sk] = float(pcu.get(sk, 0.0)) + float(sv)

  for p in sorted(set(paths)):
    if not p.is_file():
      continue
    text = p.read_text(encoding="utf-8", errors="replace").strip()
    if not text:
      continue
    files_read += 1
    src_id = str(p)
    if p.suffix == ".jsonl":
      for line in text.splitlines():
        line = line.strip()
        if line:
          obj = json.loads(line)
          if isinstance(obj, dict):
            _merge_extra_obj(obj)
            if "kernels" in obj and isinstance(obj["kernels"], list):
              for rec in obj["kernels"]:
                _add_kernel(rec, src_id, obj.get("pid"))
            elif "compiled" in obj or "name" in obj:
              _add_kernel(obj, src_id)
    else:
      obj = json.loads(text)
      if isinstance(obj, dict):
        _merge_extra_obj(obj)
      if isinstance(obj, dict) and isinstance(obj.get("kernels"), list):
        for rec in obj["kernels"]:
          _add_kernel(rec, src_id, obj.get("pid"))
      elif isinstance(obj, list):
        for rec in obj:
          _add_kernel(rec, src_id)
      elif isinstance(obj, dict) and "compiled" in obj:
        _add_kernel(obj, src_id)

  dead_kernels: list[dict[str, Any]] = []
  total_compiled = 0
  total_executed = 0
  by_tier: dict[str, list[dict[str, Any]]] = defaultdict(list)
  for k in kernels:
    comp = int(k.get("compiled", 0))
    exe = int(k.get("executed", 0))
    total_compiled += comp
    total_executed += exe
    if comp > 0 and exe == 0:
      dead_kernels.append({
          "name": str(k.get("name", "")),
          "tag": str(k.get("tag", "")),
          "tier": str(k.get("tier", "")),
          "compiled": comp,
          "executed": exe,
      })
    raw_tier = str(k.get("tier") or "").strip()
    tier = raw_tier.upper() if raw_tier else "UNKNOWN"
    by_tier[tier].append(k)
    kname = str(k.get("name", ""))
    if kname:
      tiers_by_name[kname].add(tier)

  compile_overall = _summarize_compile_ms(kernels)
  compile_by_tier = {t: _summarize_compile_ms(rs) for t, rs in sorted(by_tier.items())}
  ht_probe_kernels = []
  by_kind_non_d: dict[str, list[dict[str, Any]]] = defaultdict(list)
  executed_by_kind: Counter[str] = Counter()
  executed_non_d_by_kind: Counter[str] = Counter()
  rows_non_d_by_kind: Counter[str] = Counter()
  has_rows_non_d_by_kind: set[str] = set()
  for k in kernels:
    ktag = str(k.get("tag") or "").strip()
    kname = str(k.get("name") or "").strip()
    name_prefix = re.sub(r"-\d+$", "", kname)
    kind = _classify_module_kind(ktag or name_prefix)
    exe_k = int(k.get("executed", 0))
    executed_by_kind[kind] += exe_k
    raw_tier = str(k.get("tier") or "").strip().upper()
    if raw_tier != "D":
      by_kind_non_d[kind].append(k)
      if "rows" in k:
        has_rows_non_d_by_kind.add(kind)
        executed_non_d_by_kind[kind] += exe_k
        rows_non_d_by_kind[kind] += int(k.get("rows", 0))
    if _HT_PROBE_KERNEL_TAG_RE.match(ktag) or _HT_PROBE_KERNEL_TAG_RE.match(name_prefix):
      ht_probe_kernels.append(k)
  ht_probe_compile_ms = _summarize_compile_ms(ht_probe_kernels)
  compile_ms_by_kind = {
      kind: _summarize_compile_ms(rs) for kind, rs in sorted(by_kind_non_d.items())
  }

  def _avg_rows_entry(rows_v: int, calls_v: int, has_rows: bool) -> dict[str, Any]:
    return {
        "rows": rows_v,
        "calls": calls_v,
        "avg": round(rows_v / calls_v, 2) if (calls_v > 0 and has_rows) else None,
    }

  avg_rows_per_jit_call = {
      "overall": _avg_rows_entry(
          sum(rows_non_d_by_kind.values()),
          sum(executed_non_d_by_kind.values()),
          bool(has_rows_non_d_by_kind),
      ),
      "group_agg": _avg_rows_entry(
          rows_non_d_by_kind["group_agg"],
          executed_non_d_by_kind["group_agg"],
          "group_agg" in has_rows_non_d_by_kind,
      ),
      "ht_probe": _avg_rows_entry(
          rows_non_d_by_kind["ht_probe"],
          executed_non_d_by_kind["ht_probe"],
          "ht_probe" in has_rows_non_d_by_kind,
      ),
  }

  # Q13b indicator: Tier A verifyModule > 20% of total AND > 0.3 ms (mean or p50).
  tier_a = compile_by_tier.get("A")
  q13b_relax_candidate = False
  if tier_a and tier_a["count"] > 0:
    vs = tier_a["stages_ms"]["verify"]
    q13b_relax_candidate = vs["pct_of_total"] > 20.0 and vs["mean"] > 0.3

  stage_opt_fires = sum(stage_opt_totals.get(k, 0) for k in STAGE_OPT_FIRE_KEYS)
  stage_opt_total_facts = sum(stage_opt_totals.values())
  mat_per_pipe = (
      round(mat_boundaries_total / pipelines_total, 4)
      if pipelines_total > 0
      else None
  )

  summary = {
      "files_read": files_read,
      "kernel_records": len(kernels),
      "total_compiled": total_compiled,
      "total_executed": total_executed,
      "dead_compile_count": len(dead_kernels),
      "dead_compiles": dead_kernels,
      "compile_ms": compile_overall,
      "compile_ms_by_tier": compile_by_tier,
      "compile_ms_by_kind": compile_ms_by_kind,
      "executed_by_kind": dict(sorted(executed_by_kind.items())),
      "avg_rows_per_jit_call": avg_rows_per_jit_call,
      "ht_probe_compile_ms": ht_probe_compile_ms,
      "q13b_verify_relax_candidate": q13b_relax_candidate,
      "stage_opt_present": stage_opt_present,
      "stage_opt": dict(sorted(stage_opt_totals.items())),
      "stage_opt_fires": stage_opt_fires,
      "stage_opt_total_facts": stage_opt_total_facts,
      "materialization_boundaries": mat_boundaries_total,
      "pipelines": pipelines_total,
      "materialization_boundaries_per_pipeline": mat_per_pipe,
  }
  return summary, dict(tiers_by_name), dict(rows_by_name)


def _load_jit_stats_with_tiers(
    paths: Iterable[Path],
) -> tuple[dict[str, Any], dict[str, set[str]]]:
  """Load `jit_stats*.json[l]` files, returning `(summary, tiers_by_name)`."""
  summary, tiers, _ = _load_jit_stats_full(paths)
  return summary, tiers


def load_jit_stats(paths: Iterable[Path]) -> dict[str, Any]:
  """Load `jit_stats*.json` / `*.jsonl` files and aggregate per-kernel stats."""
  summary, _, _ = _load_jit_stats_full(paths)
  return summary


# ---------------------------------------------------------------------------
# Source scan: MemoryEffects::unknown
# ---------------------------------------------------------------------------


def scan_memory_effects_unknown(root: Path) -> dict[str, Any]:
  """Count `MemoryEffects::unknown(` in production C++ under expression/ & executor/."""
  by_file: dict[str, int] = {}
  prod_files, _ = cw.discover_cpp_files(root)
  for rel in prod_files:
    if not (rel.startswith("expression/") or rel.startswith("executor/")):
      continue
    raw = (root / rel).read_text(encoding="utf-8", errors="replace")
    if "MemoryEffects::unknown" not in raw:
      continue
    stripped = cw.strip_comments_and_strings(raw)
    n = len(_MEM_EFFECTS_UNKNOWN_RE.findall(stripped))
    if n:
      by_file[rel] = n
  total = sum(by_file.values())
  unjustified = sum(
      max(0, n - JUSTIFIED_MEMORY_EFFECTS_UNKNOWN.get(rel, 0))
      for rel, n in by_file.items()
  )
  return {
      "total": total,
      "unjustified": unjustified,
      "by_file": dict(sorted(by_file.items())),
  }


# ---------------------------------------------------------------------------
# Corpus analysis
# ---------------------------------------------------------------------------


def analyze_dump_dir(
    label: str,
    dump_dir: Path,
    *,
    objdump_bin: str | None = None,
    mca_bin: str | None = None,
    mca_limit: int = 5,
    extra_stats_paths: Iterable[Path] = (),
    explain_paths: Iterable[Path] = (),
) -> dict[str, Any]:
  """Analyze one `TINYLAMB_JIT_DUMP_DIR` directory."""
  ll_files = sorted(
      p for p in dump_dir.glob("*.ll")
      if p.is_file() and not p.name.endswith(".pre.ll")
  )
  # Collect jit_stats*.json[l] up front so module stems can be matched to
  # their compilation tier (used to isolate diagnostic Tier D / O0 modules).
  stat_paths = list(dump_dir.glob("jit_stats*.json")) + list(
      dump_dir.glob("jit_stats*.jsonl")
  )
  stat_paths.extend(extra_stats_paths)
  jit_stats, tiers_by_name, rows_by_name = _load_jit_stats_full(
      stat_paths
  )

  by_tag: dict[str, Counter[str]] = defaultdict(Counter)
  totals: Counter[str] = Counter()
  max_fns_per_module_by_kind: dict[str, int] = {}
  dead_empty_loops_by_kind: Counter[str] = Counter()
  dead_empty_loop_fns: list[str] = []
  scalar_stage_non_align_ptrtoint_fns: list[str] = []
  scalar_stage_alloca_mods: list[str] = []
  bc_unlined_fns: list[str] = []
  has_avx512f = False
  target_cpu = ""
  hot_fns: list[dict[str, Any]] = []
  opt_hot_fns: list[dict[str, Any]] = []
  mca_candidates: list[tuple[int, str, list[str], str]] = []
  obj_files_seen = 0
  obj_files_parsed = 0
  const_div_ir_idiv = 0
  post_ir_hashes: set[str] = set()
  duplicate_post_modules = 0
  executed_rows_total = 0
  simd_executed_rows = 0
  ss_opt_candidate_mods = 0

  for ll_path in ll_files:
    m = _TAG_SEQ_RE.match(ll_path.name)
    tag = m.group(1) if m else ll_path.stem
    stem = ll_path.name[:-3]
    pre_path = dump_dir / f"{stem}.pre.ll"
    obj_path = dump_dir / f"{stem}.o"
    # Fail closed: classify as diagnostic Tier D (O0) only when every stats
    # record for `stem` explicitly reports tier "D" (missing stats, unknown
    # tiers, or multi-PID collisions such as {"A", "D"} stay in non-Tier-D).
    is_tier_d = tiers_by_name.get(stem) == {"D"}
    if is_tier_d:
      totals["tier_d_modules"] += 1

    post_ir = ll_path.read_text(encoding="utf-8", errors="replace")
    norm_post_hash = hashlib.sha256(
        re.sub(r"\s+", " ", post_ir).strip().encode("utf-8")
    ).hexdigest()
    if norm_post_hash in post_ir_hashes:
      duplicate_post_modules += 1
    else:
      post_ir_hashes.add(norm_post_hash)
    pre_ir = (
        pre_path.read_text(encoding="utf-8", errors="replace")
        if pre_path.is_file()
        else None
    )
    ir_m = parse_ir_module(tag, post_ir, pre_ir)
    has_avx512f = has_avx512f or ir_m["has_avx512f"]
    if not target_cpu and ir_m["target_cpu"]:
      target_cpu = ir_m["target_cpu"]

    tc = by_tag[tag]
    tc["files"] += 1
    tc["pre_files"] += int(ir_m["has_pre"])
    tc["pre_vec_files"] += int(ir_m["pre_vec"])
    tc["vec_files"] += int(ir_m["post_vec"])
    # Loop-free `_exec_single` kernels (O(1) COUNT(*)) have nothing to
    # vectorize, so only looping ones enter the SIMD ratio.
    has_ga_exec_single = tag == "tinylamb_group_agg" and any(
        _MANGLE_SUFFIX_RE.sub("", name) == "tinylamb_group_agg_exec_single"
        and _may_loop(body)
        for name, body in _iter_ir_functions(post_ir)
    )
    if has_ga_exec_single:
      tc["single_files"] += 1
      tc["single_vec_files"] += int(ir_m["post_vec"])

    totals["modules"] += 1
    totals["pre_modules"] += int(ir_m["has_pre"])
    totals["vec_files"] += int(ir_m["post_vec"])
    totals["fmf_violations"] += ir_m["fmf_pre"] + ir_m["fmf_post"]
    totals["inttoptr_pre"] += ir_m["inttoptr_pre"]
    totals["inttoptr_post"] += ir_m["inttoptr_post"]
    totals["ptrtoint_pre"] += ir_m["ptrtoint_pre"]
    totals["ptrtoint_post"] += ir_m["ptrtoint_post"]
    totals["alloca_post"] += ir_m["alloca_post"]
    if not is_tier_d:
      totals["hot_non_tier_d_alloca"] += ir_m["hot_alloca_post"]
      totals["non_tier_d_alloca"] += ir_m["alloca_post"]
      totals["hot_loop_volatile_loads"] += ir_m["hot_loop_volatile_loads"]
      if ir_m["stack_scratch"] > 0 and _classify_module_kind(tag) == "scalar_stage":
        totals["scalar_stage_alloca"] += ir_m["stack_scratch"]
        scalar_stage_alloca_mods.append(stem)
    totals["zero_call_unvec_scalar_stage_modules"] += ir_m[
        "zero_call_unvec_scalar_stage"
    ]
    totals["with_overflow_post"] += ir_m["with_overflow_post"]
    totals["masked_io_post"] += ir_m["masked_io_post"]
    totals["compressstore_post"] += ir_m["compressstore_post"]
    totals["bm_scan_pre"] += ir_m["bm_scan_pre"]
    totals["bm_scan_labels"] += ir_m["bm_scan_labels"]
    totals["bm_scan_b"] += ir_m["bm_scan_b"]
    totals["null_rmw_hot"] += ir_m["null_rmw_hot"]
    totals["deref_pre"] += ir_m["deref_pre"]
    totals["deref_post"] += ir_m["deref_post"]
    totals["deref_drop"] += ir_m["deref_drop"]
    totals["deref_dropped_modules"] += ir_m["deref_dropped_module"]
    totals["nonnull_drop"] += ir_m["nonnull_drop"]
    totals["align_drop"] += ir_m["align_drop"]
    totals["range_md_drop"] += ir_m["range_md_drop"]
    totals["exp_fn_attr_drops"] += ir_m["exp_fn_attr_drops"]
    totals["no_licm_fn_count"] += ir_m["no_licm_fn_count"]
    if not is_tier_d:
      totals["hot_loop_invariant_reloads"] += ir_m[
          "hot_loop_invariant_reloads"
      ]
      if tag in ("tinylamb_scalar_stage", "tinylamb_reduce_stage"):
        totals["hot_loop_invariant_reloads_stage"] += ir_m[
            "hot_loop_invariant_reloads"
        ]
      elif tag.startswith("tinylamb_group_agg"):
        totals["hot_loop_invariant_reloads_group_agg"] += ir_m[
            "hot_loop_invariant_reloads"
        ]
      if tag == "tinylamb_scalar_stage" and ir_m["has_stage_opt_candidate"]:
        ss_opt_candidate_mods += 1
      totals["not_null_memset_count"] += ir_m["not_null_memset_count"]
      totals["ht_probe_fns"] += ir_m["ht_probe_fns"]
      totals["ht_probe_prefetch_req_fns"] += ir_m["ht_probe_prefetch_req_fns"]
      totals["ht_probe_prefetch_fns"] += ir_m["ht_probe_prefetch_fns"]
      totals["ht_probe_helper_calls"] += ir_m["ht_probe_helper_calls"]
      if ir_m["ht_probe_fns"] > 0:
        totals["ht_probe_modules"] += 1
        totals["ht_probe_rows_executed"] += rows_by_name.get(stem, 0)
      if ir_m["ht_probe_stage_fns"] > 0:
        totals["ht_probe_max_fns_per_module"] = max(
            totals["ht_probe_max_fns_per_module"], ir_m["ht_probe_stage_fns"]
        )
      if ir_m["is_encoded_read_module"]:
        totals["encoded_read_modules"] += 1
        totals["encoded_read_rows_executed"] += rows_by_name.get(stem, 0)
      if ir_m["is_window_stage_module"]:
        totals["window_stage_modules"] += 1
        totals["window_stage_rows_executed"] += rows_by_name.get(stem, 0)
      if ir_m["is_sort_stage_module"]:
        totals["sort_stage_modules"] += 1
        totals["sort_stage_rows_executed"] += rows_by_name.get(stem, 0)
      totals["narrow_lane_modules"] += int(ir_m["narrow_lane_vecs"] > 0)
      totals["reduce_sel_scalar_fallback_count"] += ir_m[
          "reduce_sel_scalar_fallback"
      ]
      kind = ir_m["module_kind"]
      cold_cap = MAX_COLD_PRESERVE_MOST_HELPERS_BY_KIND.get(kind, 0)
      counted_fns = int(ir_m["defined_fns"]) - min(
          int(ir_m["cold_preserve_most_helpers"]), cold_cap
      )
      max_fns_per_module_by_kind[kind] = max(
          max_fns_per_module_by_kind.get(kind, 0), counted_fns
      )
      dl_cnt = int(ir_m["dead_empty_loops"])
      totals["dead_empty_loops"] += dl_cnt
      if dl_cnt > 0:
        dead_empty_loops_by_kind[kind] += dl_cnt
        for dl_fn in ir_m["dead_empty_loop_fns"]:
          dead_empty_loop_fns.append(f"{stem}:{dl_fn}")
      totals["scalar_stage_non_align_ptrtoint"] += int(
          ir_m["scalar_stage_non_align_ptrtoint"]
      )
      for pti_fn in ir_m["scalar_stage_non_align_ptrtoint_fns"]:
        scalar_stage_non_align_ptrtoint_fns.append(f"{stem}:{pti_fn}")
      totals["scalar_stage_numeric_ptrtoint"] += int(
          ir_m["scalar_stage_numeric_ptrtoint"]
      )
      bc_pre = int(ir_m["bc_calls_pre"])
      bc_post = int(ir_m["bc_calls_post"])
      totals["bc_calls_pre"] += bc_pre
      totals["bc_calls_post"] += bc_post
      totals["bc_calls_inlined"] += max(0, bc_pre - bc_post)
      for bfn in ir_m["bc_unlined_fns"]:
        bc_unlined_fns.append(f"{stem}:{bfn}")
      if kind == "ht_probe":
        if ir_m["has_alias_scope"]:
          totals["ht_probe_alias_scope_mods"] += 1
        else:
          totals["ht_probe_missing_alias_scope_mods"] += 1
      elif kind == "window":
        if ir_m["has_alias_scope"]:
          totals["window_alias_scope_mods"] += 1
        else:
          totals["window_missing_alias_scope_mods"] += 1

    mod_obj_simd: bool | None = None
    if obj_path.is_file():
      obj_files_seen += 1
      if objdump_bin:
        disasm = _run_objdump(objdump_bin, obj_path)
        om = parse_objdump_text(disasm)
        obj_files_parsed += 1
        mod_obj_simd = bool(om["has_simd"])
        tc["obj_files"] += 1
        tc["obj_simd_files"] += int(om["has_simd"])
        if has_ga_exec_single:
          tc["single_obj_files"] += 1
          tc["single_obj_simd_files"] += int(om["has_simd"])
        totals["ltext_files"] += int(om["has_ltext"])
        totals["total_insns"] += om["total_insns"]
        totals["hot_insns"] += om["hot_insns"]
        totals["hot_rsp_refs"] += om["hot_rsp_refs"]
        if is_tier_d:
          totals["tier_d_obj_files"] += 1
          totals["tier_d_hot_insns"] += om["hot_insns"]
          totals["tier_d_hot_rsp_refs"] += om["hot_rsp_refs"]
        else:
          totals["opt_hot_insns"] += om["hot_insns"]
          totals["opt_hot_rsp_refs"] += om["hot_rsp_refs"]
        totals["movabs_total"] += om["movabs_total"]
        totals["movabs_relocs"] += om["movabs_relocs"]
        totals["abs64_relocs"] += om["abs64_relocs"]
        totals["idiv"] += om["idiv"]
        totals["udiv"] += om["udiv"]
        totals["vpcompress"] += om["vpcompress"]
        totals["zmm_insns"] += om["zmm_insns"]
        totals["ymm_insns"] += om["ymm_insns"]
        totals["neon_insns"] += om["neon_insns"]
        if ir_m["has_const_div_ir"]:
          const_div_ir_idiv += om["idiv"]
        for fn in om["functions"]:
          if fn["hot"] and fn["insns"] > 0:
            ratio = fn["rsp_refs"] / fn["insns"]
            entry: dict[str, Any] = {
                "module": stem,
                "name": fn["name"],
                "insns": fn["insns"],
                "rsp_refs": fn["rsp_refs"],
                "rsp_ratio": round(ratio, 4),
            }
            if is_tier_d:
              entry["tier"] = "D"
            hot_fns.append(entry)
            if not is_tier_d:
              opt_hot_fns.append(entry)
            if mca_bin and not is_tier_d:
              mca_candidates.append((
                  fn["insns"],
                  f"{stem}:{fn['name']}",
                  om["_fn_asm"].get(fn["name"], []),
                  ir_m["target_cpu"] or target_cpu,
              ))
    if not is_tier_d:
      mod_rows = rows_by_name.get(stem, 0)
      if mod_rows > 0:
        executed_rows_total += mod_rows
        mod_is_simd = (
            mod_obj_simd if mod_obj_simd is not None else ir_m["post_vec"]
        )
        if tag == "tinylamb_reduce_stage" and ir_m["reduce_sel_scalar_fallback"] > 0:
          mod_is_simd = False
        if mod_is_simd:
          simd_executed_rows += mod_rows

  # Compute scalar_stage vec_files% and group_agg SIMD counts.
  ss = by_tag.get("tinylamb_scalar_stage", Counter())
  ss_files = ss["files"]
  ss_vec = ss["vec_files"]
  ss_vec_pct = (100.0 * ss_vec / ss_files) if ss_files > 0 else None
  enc_stage_files = by_tag.get("tinylamb_encoded_stage", Counter())["files"]

  ga = by_tag.get("tinylamb_group_agg", Counter())
  ga_files = ga["files"]
  ga_simd = ga["obj_simd_files"] if ga["obj_files"] > 0 else ga["vec_files"]
  ga_single_files = ga["single_files"]
  ga_single_simd = (
      ga["single_obj_simd_files"]
      if ga["single_obj_files"] > 0
      else ga["single_vec_files"]
  )
  ga_single_simd_pct = (
      (100.0 * ga_single_simd / ga_single_files)
      if ga_single_files > 0
      else None
  )

  hot_insns = totals["hot_insns"]
  hot_rsp_ratio = (totals["hot_rsp_refs"] / hot_insns) if hot_insns > 0 else None
  hot_fns.sort(key=lambda x: (x["rsp_ratio"], x["insns"]), reverse=True)
  eligible_hot_fns = [f for f in hot_fns if f["insns"] >= 20]
  hot_rsp_max = eligible_hot_fns[0]["rsp_ratio"] if eligible_hot_fns else None

  opt_hot_insns = totals["opt_hot_insns"]
  hot_rsp_ratio_non_tier_d = (
      (totals["opt_hot_rsp_refs"] / opt_hot_insns) if opt_hot_insns > 0 else None
  )
  opt_hot_fns.sort(key=lambda x: (x["rsp_ratio"], x["insns"]), reverse=True)
  eligible_opt_hot_fns = [f for f in opt_hot_fns if f["insns"] >= 20]
  hot_rsp_max_non_tier_d = (
      eligible_opt_hot_fns[0]["rsp_ratio"] if eligible_opt_hot_fns else None
  )

  tier_d_hot_insns = totals["tier_d_hot_insns"]
  tier_d_hot_rsp_ratio = (
      (totals["tier_d_hot_rsp_refs"] / tier_d_hot_insns)
      if tier_d_hot_insns > 0
      else None
  )

  # Optional llvm-mca auxiliary summary on largest non-Tier-D hot functions.
  mca_summary: list[dict[str, Any]] = []
  if mca_bin and mca_candidates:
    mca_candidates.sort(key=lambda x: x[0], reverse=True)
    for _insns, fn_id, asm_lines, cpu in mca_candidates[:max(0, mca_limit)]:
      res = _run_mca_summary(mca_bin, asm_lines, cpu)
      if res is not None:
        mca_summary.append({"function": fn_id, **res})

  tag_summary = {}
  for tag, c in sorted(by_tag.items()):
    f = c["files"]
    tag_summary[tag] = {
        **dict(c),
        "vec_pct": round(100.0 * c["vec_files"] / f, 2) if f else 0.0,
    }

  totals["duplicate_post_modules"] = duplicate_post_modules
  totals["executed_rows_total"] = executed_rows_total
  totals["simd_executed_rows"] = simd_executed_rows
  deref_pre = totals["deref_pre"]
  deref_drop_pct = (
      round(100.0 * totals["deref_drop"] / deref_pre, 2) if deref_pre > 0 else 0.0
  )
  simd_executed_row_pct = (
      round(100.0 * simd_executed_rows / executed_rows_total, 2)
      if executed_rows_total > 0
      else None
  )
  # Keep stage_opt_fire_rate scaled to scalar_stage modules when present so
  # corpora with encoded_stage modules stay comparable across baselines.
  if jit_stats.get("stage_opt_present") and ss_files > 0:
    stage_opt_fire_rate = round(jit_stats["stage_opt_fires"] / ss_files, 4)
  elif (
      jit_stats.get("stage_opt_present")
      and enc_stage_files > 0
      and jit_stats["stage_opt_fires"] > 0
  ):
    stage_opt_fire_rate = round(
        jit_stats["stage_opt_fires"] / enc_stage_files, 4
    )
  else:
    stage_opt_fire_rate = None
  explain_info = parse_explain_materialization_boundaries(explain_paths)
  mat_bounds_per_pipeline = (
      explain_info["materialization_boundaries_per_pipeline"]
      if explain_info["files_read"] > 0
      else jit_stats.get("materialization_boundaries_per_pipeline")
  )

  return {
      "label": label,
      "dump_dir": str(dump_dir),
      "target_cpu": target_cpu,
      "has_avx512f": has_avx512f,
      "obj_files_seen": obj_files_seen,
      "obj_files_parsed": obj_files_parsed,
      "scalar_stage_files": ss_files,
      "scalar_stage_vec_files": ss_vec,
      "scalar_stage_vec_pct": round(ss_vec_pct, 2) if ss_vec_pct is not None else None,
      "encoded_stage_files": enc_stage_files,
      "scalar_stage_opt_candidate_mods": ss_opt_candidate_mods,
      "simd_executed_row_pct": simd_executed_row_pct,
      "stage_opt_fire_rate": stage_opt_fire_rate,
      "materialization_boundaries_per_pipeline": mat_bounds_per_pipeline,
      "explain_materialization": explain_info,
      "group_agg_files": ga_files,
      "group_agg_simd_files": ga_simd,
      "group_agg_single_files": ga_single_files,
      "group_agg_single_simd_files": ga_single_simd,
      "group_agg_single_simd_pct": (
          round(ga_single_simd_pct, 2) if ga_single_simd_pct is not None else None
      ),
      "hot_rsp_ratio": round(hot_rsp_ratio, 4) if hot_rsp_ratio is not None else None,
      "hot_rsp_max_ratio": round(hot_rsp_max, 4) if hot_rsp_max is not None else None,
      "worst_hot_fns": (eligible_hot_fns or hot_fns)[:5],
      "hot_rsp_ratio_non_tier_d": (
          round(hot_rsp_ratio_non_tier_d, 4)
          if hot_rsp_ratio_non_tier_d is not None
          else None
      ),
      "hot_rsp_max_ratio_non_tier_d": (
          round(hot_rsp_max_non_tier_d, 4)
          if hot_rsp_max_non_tier_d is not None
          else None
      ),
      "worst_hot_fns_non_tier_d": (eligible_opt_hot_fns or opt_hot_fns)[:5],
      "tier_d_hot_rsp_ratio": (
          round(tier_d_hot_rsp_ratio, 4)
          if tier_d_hot_rsp_ratio is not None
          else None
      ),
      "const_div_ir_idiv": const_div_ir_idiv,
      "deref_drop_pct": deref_drop_pct,
      "max_fns_per_module_by_kind": dict(sorted(max_fns_per_module_by_kind.items())),
      "dead_empty_loops_by_kind": dict(sorted(dead_empty_loops_by_kind.items())),
      "dead_empty_loop_fns": dead_empty_loop_fns,
      "scalar_stage_non_align_ptrtoint_fns": scalar_stage_non_align_ptrtoint_fns,
      "scalar_stage_alloca_mods": scalar_stage_alloca_mods,
      "bc_unlined_fns": bc_unlined_fns,
      "totals": {
          k: totals[k]
          for k in (
              "modules", "pre_modules", "vec_files", "fmf_violations",
              "inttoptr_pre", "inttoptr_post", "ptrtoint_pre", "ptrtoint_post",
              "alloca_post", "hot_non_tier_d_alloca",
              "non_tier_d_alloca", "scalar_stage_alloca",
              "hot_loop_volatile_loads",
              "zero_call_unvec_scalar_stage_modules",
              "duplicate_post_modules",
              "with_overflow_post", "masked_io_post",
              "compressstore_post", "bm_scan_pre", "bm_scan_labels",
              "bm_scan_b", "null_rmw_hot", "deref_pre", "deref_post",
              "deref_drop", "deref_dropped_modules",
              "nonnull_drop", "align_drop", "range_md_drop", "exp_fn_attr_drops",
              "ltext_files",
              "total_insns", "hot_insns", "hot_rsp_refs",
              "opt_hot_insns", "opt_hot_rsp_refs",
              "tier_d_modules", "tier_d_obj_files",
              "tier_d_hot_insns", "tier_d_hot_rsp_refs",
              "movabs_total",
              "movabs_relocs", "abs64_relocs", "idiv", "udiv", "vpcompress",
              "zmm_insns", "ymm_insns", "neon_insns",
              "no_licm_fn_count", "hot_loop_invariant_reloads",
              "hot_loop_invariant_reloads_stage",
              "hot_loop_invariant_reloads_group_agg",
              "not_null_memset_count", "reduce_sel_scalar_fallback_count",
              "executed_rows_total", "simd_executed_rows",
              "ht_probe_modules", "ht_probe_fns", "ht_probe_prefetch_req_fns",
              "ht_probe_prefetch_fns", "ht_probe_helper_calls",
              "ht_probe_rows_executed", "ht_probe_max_fns_per_module",
              "encoded_read_modules", "encoded_read_rows_executed",
              "window_stage_modules", "window_stage_rows_executed",
              "sort_stage_modules", "sort_stage_rows_executed",
              "narrow_lane_modules",
              "dead_empty_loops",
              "scalar_stage_non_align_ptrtoint",
              "scalar_stage_numeric_ptrtoint",
              "ht_probe_alias_scope_mods",
              "ht_probe_missing_alias_scope_mods",
              "window_alias_scope_mods",
              "window_missing_alias_scope_mods",
              "bc_calls_pre",
              "bc_calls_post",
              "bc_calls_inlined",
          )
      },
      "by_tag": tag_summary,
      "jit_stats": jit_stats,
      "mca": mca_summary,
  }


# ---------------------------------------------------------------------------
# Gate threshold evaluation (plan §7.2)
# ---------------------------------------------------------------------------


def evaluate_gate(
    gate: str,
    corpora: dict[str, dict[str, Any]],
    mem_effects: dict[str, Any] | None,
    *,
    scope: str = "all",
    baseline: dict[str, Any] | None = None,
    allow_missing_stats: bool = False,
    check_dead_in_jit_test: bool = False,
    require_vpcompress: bool = False,
    strict_per_fn_rsp: bool = False,
    max_per_fn_rsp: float | None = None,
    require_ht_probe: bool = False,
    require_narrow_lanes: bool = False,
    require_encoded_reads: bool = False,
    require_window_stage: bool = False,
    require_sort_stage: bool = False,
    require_zero_probe_fallback: bool = False,
    require_lazy_ht_probe: bool = False,
    max_ht_probe_compile_ms: float = 50.0,
    max_fns_per_module: int | None = None,
    max_module_compile_ms: float | None = None,
    require_ht_window_alias_scope: bool = False,
    forbid_numeric_ptrtoint: bool = False,
    require_filter_reduce_fusion: bool = False,
    require_group_agg_no_inv_reload: bool = False,
) -> tuple[list[str], list[str]]:
  """Evaluate plan §7.2 thresholds for `gate` (`G0`..`G5`).

  Returns `(failures, notes)`.
  """
  if gate not in GATES:
    raise ValueError(f"unknown gate: {gate!r} (expected one of {GATES})")
  g = int(gate[1:])
  failures: list[str] = []
  notes: list[str] = []
  base_corpora = (baseline or {}).get("corpora", {})

  if not corpora:
    failures.append("no dump directories supplied")
    return failures, notes

  any_avx512_filter = False
  total_vpcompress = 0

  for label, c in sorted(corpora.items()):
    t = c["totals"]
    bc = base_corpora.get(label)
    bt = bc.get("totals", {}) if isinstance(bc, dict) else {}
    eff_scope = label if label in ("jit_test", "sql", "tpcds", "const_div") else scope

    if t["modules"] == 0:
      failures.append(f"[{label}] 0 .ll modules found in {c['dump_dir']}")
      continue

    if g >= 1 and c["obj_files_seen"] == 0:
      failures.append(
          f"[{label}] 0 .o object files found in {c['dump_dir']} "
          f"(required at {gate} for .ltext/movabs/rsp/idiv/vpcompress checks)"
      )
    elif c["obj_files_seen"] > 0 and c["obj_files_parsed"] == 0:
      failures.append(
          f"[{label}] {c['obj_files_seen']} .o file(s) present but llvm-objdump unavailable"
      )

    # 1. Fast-math flags: strictly 0 at every gate.
    if t["fmf_violations"] > 0:
      failures.append(
          f"[{label}] forbidden fast-math flag(s) (fast/reassoc/contract/nsz): "
          f"{t['fmf_violations']} != 0"
      )

    # 2. Dead compiles: compiled > 0 && executed == 0 == 0.
    js = c["jit_stats"]
    enforce_dead = (eff_scope != "jit_test") or check_dead_in_jit_test
    if js["files_read"] == 0:
      if enforce_dead and not allow_missing_stats:
        failures.append(
            f"[{label}] missing jit_stats*.json[l] (cannot verify "
            "compiled>0 && executed==0; pass --allow-missing-stats only for "
            "pre-instrumentation dumps)"
        )
      else:
        notes.append(f"[{label}] jit_stats missing (dead-compile check skipped)")
    elif js["dead_compile_count"] > 0:
      names = ", ".join(d["name"] for d in js["dead_compiles"][:5])
      msg = (
          f"[{label}] compiled>0 && executed==0: {js['dead_compile_count']} "
          f"kernel(s) ({names})"
      )
      if enforce_dead:
        failures.append(msg)
      else:
        notes.append(f"{msg} (jit_test compile-only unit tests noted)")

    # 3. inttoptr: pre == 0 always; post monotonic at G0, 0 at G1+.
    if t["inttoptr_pre"] > 0:
      failures.append(f"[{label}] .pre.ll inttoptr={t['inttoptr_pre']} (must be 0)")
    if g >= 1:
      if t["inttoptr_post"] > 0:
        failures.append(f"[{label}] .ll inttoptr={t['inttoptr_post']} (must be 0 at {gate})")
    elif "inttoptr_post" in bt and t["inttoptr_post"] > bt["inttoptr_post"]:
      failures.append(
          f"[{label}] .ll inttoptr regressed: {bt['inttoptr_post']} -> {t['inttoptr_post']}"
      )

    # 4. bm.scan and null_rmw in hot fns: 0 at G0+.
    if t["bm_scan_labels"] > 0 or t["bm_scan_b"] > 0 or t.get("bm_scan_pre", 0) > 0:
      failures.append(
          f"[{label}] bm.scan present in IR: pre={t.get('bm_scan_pre', 0)} "
          f"labels={t['bm_scan_labels']} refs={t['bm_scan_b']} "
          f"(must be 0 at {gate})"
      )
    if t["null_rmw_hot"] > 0:
      failures.append(
          f"[{label}] null_rmw in hot non-group_agg fns={t['null_rmw_hot']} "
          f"(must be 0 at {gate})"
      )

    # 5. dereferenceable drop after inline: record at G0, 0 at G1+.
    if g >= 1 and (t["deref_drop"] > 0 or t["deref_dropped_modules"] > 0):
      failures.append(
          f"[{label}] dereferenceable dropped after inline: "
          f"pre={t['deref_pre']} post={t['deref_post']} drop={t['deref_drop']} "
          f"({t['deref_dropped_modules']} module(s) dropped to 0; must be 0 at {gate})"
      )

    # 6. .ltext and movabs relocations: record at G0, 0 at G1+.
    if g >= 1 and c["obj_files_parsed"] > 0:
      if t["ltext_files"] > 0:
        failures.append(f"[{label}] .ltext object files={t['ltext_files']} (must be 0 at {gate})")
      if t["movabs_relocs"] > 0:
        failures.append(f"[{label}] movabs relocations={t['movabs_relocs']} (must be 0 at {gate})")

    # 7. Hot-fn (%rsp) ratio: monotonic non-increasing at G0 (all-tier to stay
    # comparable with pre-jit_stats baselines), < 5% at G1+ excluding diagnostic
    # Tier D (O0) modules (still reported separately).
    tier_d_rsp = c.get("tier_d_hot_rsp_ratio")
    tier_d_objs = int(t.get("tier_d_obj_files", 0))
    tier_d_hot_insns = int(t.get("tier_d_hot_insns", 0))
    if g >= 1:
      rsp = (
          c["hot_rsp_ratio_non_tier_d"]
          if "hot_rsp_ratio_non_tier_d" in c
          else c["hot_rsp_ratio"]
      )
      rsp_max = (
          c["hot_rsp_max_ratio_non_tier_d"]
          if "hot_rsp_max_ratio_non_tier_d" in c
          else c["hot_rsp_max_ratio"]
      )
      worst_list = (
          c["worst_hot_fns_non_tier_d"]
          if "worst_hot_fns_non_tier_d" in c
          else c["worst_hot_fns"]
      )
      if tier_d_rsp is not None:
        notes.append(
            f"[{label}] excluded {tier_d_objs} diagnostic Tier D (O0) object(s) "
            f"from {gate} hot-fn (%rsp) gate "
            f"(tier_d={tier_d_rsp * 100:.2f}%, {tier_d_hot_insns} hot insns)"
        )
      if strict_per_fn_rsp:
        per_fn_rsp_limit: float | None = STRICT_MAX_PER_FN_RSP
      elif max_per_fn_rsp is not None:
        per_fn_rsp_limit = max_per_fn_rsp if max_per_fn_rsp > 0.0 else None
      elif g >= 5:
        per_fn_rsp_limit = DEFAULT_MAX_PER_FN_RSP_G5
      else:
        per_fn_rsp_limit = None
      if rsp is not None:
        if rsp >= 0.05:
          suffix = " (excl. Tier D)" if tier_d_objs > 0 else ""
          failures.append(
              f"[{label}] hot-fn (%rsp) ratio{suffix}={rsp * 100:.2f}% "
              f"(must be < 5.00% at {gate})"
          )
        if per_fn_rsp_limit is not None and rsp_max is not None and rsp_max >= per_fn_rsp_limit:
          worst = next(
              (fn for fn in worst_list if fn.get("insns", 0) >= 20),
              {},
          )
          failures.append(
              f"[{label}] worst hot-fn (%rsp) ratio={rsp_max * 100:.2f}% "
              f"({worst.get('name', '?')}; must be < {per_fn_rsp_limit * 100:.2f}% at {gate})"
          )
      elif c["obj_files_parsed"] > 0 and (tier_d_hot_insns > 0 or tier_d_rsp is not None):
        failures.append(
            f"[{label}] all hot-fn instructions belong to diagnostic Tier D (O0) "
            f"({tier_d_objs} object(s), {tier_d_hot_insns} hot insns); "
            f"cannot verify non-Tier-D (%rsp) < 5.00% at {gate}"
        )
      elif c["obj_files_parsed"] > 0 and int(t.get("total_insns", 0)) > 0:
        failures.append(
            f"[{label}] 0 hot-fn instructions across {t['total_insns']} total "
            f"instructions (all functions classified non-hot); "
            f"cannot verify non-Tier-D (%rsp) < 5.00% at {gate}"
        )
    else:
      rsp = c["hot_rsp_ratio"]
      if rsp is not None and isinstance(bc, dict) and bc.get("hot_rsp_ratio") is not None:
        if rsp > bc["hot_rsp_ratio"] + 1e-9:
          failures.append(
              f"[{label}] hot-fn (%rsp) ratio regressed: "
              f"{bc['hot_rsp_ratio'] * 100:.2f}% -> {rsp * 100:.2f}%"
          )

    # 8. scalar_stage vec_files% (jit_test / default-all).
    if eff_scope in ("jit_test", "all") and c["scalar_stage_files"] > 0:
      vp = c["scalar_stage_vec_pct"]
      assert vp is not None
      if g == 0 and vp < 30.0:
        failures.append(
            f"[{label}] scalar_stage vec_files={vp:.2f}% "
            f"({c['scalar_stage_vec_files']}/{c['scalar_stage_files']}; must be >= 30.0% at G0)"
        )
      elif g >= 1 and vp < 50.0:
        failures.append(
            f"[{label}] scalar_stage vec_files={vp:.2f}% "
            f"({c['scalar_stage_vec_files']}/{c['scalar_stage_files']}; must be >= 50.0% at {gate})"
        )
      if g >= 2 and isinstance(bc, dict) and bc.get("scalar_stage_vec_pct") is not None:
        if vp + 1e-9 < bc["scalar_stage_vec_pct"]:
          failures.append(
              f"[{label}] scalar_stage vec_files regressed: "
              f"{bc['scalar_stage_vec_pct']:.2f}% -> {vp:.2f}%"
          )

    # 9. idiv on const-div / pow2-mod: monotonic at G0, 0 at G1+.
    if c["obj_files_parsed"] > 0:
      if eff_scope == "const_div":
        if g >= 1 and t["idiv"] > 0:
          failures.append(f"[{label}] const-div/pow2-mod idiv={t['idiv']} (must be 0 at {gate})")
        elif g == 0 and "idiv" in bt and t["idiv"] > bt["idiv"]:
          failures.append(f"[{label}] const-div idiv regressed: {bt['idiv']} -> {t['idiv']}")
      else:
        cidiv = c["const_div_ir_idiv"]
        if g >= 1 and cidiv > 0:
          failures.append(
              f"[{label}] idiv in modules with constant-RHS div/rem IR={cidiv} "
              f"(must be 0 at {gate})"
          )
        elif g == 0 and isinstance(bc, dict) and "const_div_ir_idiv" in bc:
          if cidiv > bc["const_div_ir_idiv"]:
            failures.append(
                f"[{label}] const_div_ir_idiv regressed: "
                f"{bc['const_div_ir_idiv']} -> {cidiv}"
            )

    # 10. tpcds group_agg SIMD: normalize by looping `_exec_single` modules
    # post-DI-10a (lazy single-function compilation) when tracked; fall back to
    # raw counts only for legacy records without `group_agg_single_files`.
    if eff_scope in ("tpcds", "all") and c["group_agg_files"] > 0:
      ga_single_n = c.get("group_agg_single_files")
      ga_single_s = c.get("group_agg_single_simd_files")
      if ga_single_n is not None:
        if ga_single_n > 0:
          cur_ratio = ga_single_s / ga_single_n
          if g >= 2 and ga_single_s == 0:
            failures.append(
                f"[{label}] group_agg SIMD files=0/{ga_single_n} compiled "
                f"_exec_single modules (must be > 0 at {gate})"
            )
          base_sn = bc.get("group_agg_single_files") if isinstance(bc, dict) else None
          base_ss = (
              bc.get("group_agg_single_simd_files")
              if isinstance(bc, dict)
              else None
          )
          if g >= 3 and isinstance(base_sn, int) and base_sn > 0 and base_ss is not None:
            base_ratio = base_ss / base_sn
            if cur_ratio + 1e-9 < base_ratio:
              failures.append(
                  f"[{label}] group_agg _exec_single SIMD ratio regressed: "
                  f"{base_ss}/{base_sn} ({base_ratio * 100:.1f}%) -> "
                  f"{ga_single_s}/{ga_single_n} ({cur_ratio * 100:.1f}%)"
              )
          elif g >= 3 and isinstance(bc, dict) and bc.get("group_agg_simd_files") is not None:
            notes.append(
                f"[{label}] baseline lacks group_agg_single_files (pre-DI-10a); "
                f"checked _exec_single SIMD {ga_single_s}/{ga_single_n} > 0 instead "
                f"of raw {bc['group_agg_simd_files']} -> {c['group_agg_simd_files']}"
            )
        else:
          base_sn = bc.get("group_agg_single_files") if isinstance(bc, dict) else None
          base_ss = (
              bc.get("group_agg_single_simd_files")
              if isinstance(bc, dict)
              else None
          )
          if g >= 3 and isinstance(base_sn, int) and base_sn > 0 and base_ss:
            failures.append(
                f"[{label}] group_agg _exec_single modules dropped to 0 "
                f"(baseline {base_ss}/{base_sn})"
            )
          else:
            notes.append(
                f"[{label}] 0/{c['group_agg_files']} group_agg modules defined a "
                "looping _exec_single (lazy DI-10a split)"
            )
      else:
        if g >= 2 and c["group_agg_simd_files"] == 0:
          failures.append(
              f"[{label}] group_agg SIMD files=0/{c['group_agg_files']} (must be > 0 at {gate})"
          )
        if g >= 3 and isinstance(bc, dict) and bc.get("group_agg_simd_files") is not None:
          if c["group_agg_simd_files"] < bc["group_agg_simd_files"]:
            failures.append(
                f"[{label}] group_agg SIMD files regressed: "
                f"{bc['group_agg_simd_files']} -> {c['group_agg_simd_files']}"
            )

    # 13. G4 execution-aware quality checks (G1+):
    #   (a) no_licm_fn_count == 0
    #   (b) hot-loop invariant reload detection == 0 on scalar/reduce stages
    #   (c) not_null_memset_count == 0 on proven non-null outputs
    #   (d) stage_opt_fire_rate > 0 when stage_opt telemetry is present
    #   (e) filtered-reduce r.sel scalar fallback == 0
    if g >= 1:
      no_licm = int(t.get("no_licm_fn_count", 0))
      if no_licm > 0:
        failures.append(
            f"[{label}] no_licm_fn_count={no_licm} "
            f"(llvm.licm.disable / tinylamb.no_licm must be 0 at {gate})"
        )
      inv_reloads = int(
          t.get(
              "hot_loop_invariant_reloads_stage",
              t.get("hot_loop_invariant_reloads", 0),
          )
      )
      if inv_reloads > 0:
        failures.append(
            f"[{label}] hot_loop_invariant_reloads={inv_reloads} "
            f"(must be 0 at {gate})"
        )
      if g >= 5 or require_group_agg_no_inv_reload:
        ga_inv_reloads = int(t.get("hot_loop_invariant_reloads_group_agg", 0))
        if ga_inv_reloads > 0:
          failures.append(
              f"[{label}] hot_loop_invariant_reloads_group_agg={ga_inv_reloads} "
              f"(must be 0 at {gate})"
          )
      nn_memset = int(t.get("not_null_memset_count", 0))
      if nn_memset > 0:
        failures.append(
            f"[{label}] not_null_memset_count={nn_memset} "
            f"(@llvm.memset in proven non-null hot scalar stage must be 0 at {gate})"
        )
      if js.get("stage_opt_present") and c["scalar_stage_files"] > 0:
        so_fires = int(js.get("stage_opt_fires", 0))
        if so_fires == 0:
          enc_stage_n = int(c.get("encoded_stage_files", 0))
          so_total_facts = int(js.get("stage_opt_total_facts", 0))
          ss_opt_cands = int(c.get("scalar_stage_opt_candidate_mods", 0))
          if enc_stage_n > 0 and so_total_facts > 0 and ss_opt_cands == 0:
            notes.append(
                f"[{label}] stage_opt_fire_rate=0.0 across "
                f"{c['scalar_stage_files']} trivial/dec64 scalar_stage module(s) "
                f"with {enc_stage_n} encoded_stage module(s) "
                f"(no integer overflow/div stage_opt fire candidates; "
                f"{so_total_facts} non-fire stage_opt fact(s) recorded)"
            )
          else:
            failures.append(
                f"[{label}] stage_opt_fire_rate=0.0 "
                f"(unchecked_proven/unchecked_guarded/in_range_detected/pow2_hints "
                f"all 0 across {c['scalar_stage_files']} scalar_stage module(s); "
                f"must be > 0 at {gate})"
            )
      rsel_fb = int(t.get("reduce_sel_scalar_fallback_count", 0))
      if rsel_fb > 0:
        failures.append(
            f"[{label}] reduce_sel_scalar_fallback_count={rsel_fb} "
            f"(r.sel fell back to scalar tinylamb_reduce_stage_gen; "
            f"must be 0 at {gate})"
        )
      # P3-2(b): Dead empty induction-only loops (e.g. COUNT(*) empty loop).
      dead_loops = int(t.get("dead_empty_loops", 0))
      dl_by_kind = c.get("dead_empty_loops_by_kind") or {}
      dl_fns_s = _format_fn_list(c.get("dead_empty_loop_fns") or [])
      if eff_scope == "jit_test":
        non_scalar_dl = dead_loops - int(dl_by_kind.get("scalar_stage", 0))
        if non_scalar_dl > 0 or dead_loops > JIT_TEST_PREEXISTING_DEAD_SCALAR_LOOPS:
          failures.append(
              f"[{label}] dead_empty_loops={dead_loops} "
              f"(by_kind={dict(sorted(dl_by_kind.items()))}{dl_fns_s}; "
              f"non-scalar must be 0 and scalar_stage <= "
              f"{JIT_TEST_PREEXISTING_DEAD_SCALAR_LOOPS} at {gate})"
          )
        elif dead_loops > 0:
          notes.append(
              f"[{label}] noted {dead_loops} pre-existing unswitched "
              f"constant-false scalar_stage dead_empty_loop(s) in jit_test"
              f"{dl_fns_s}"
          )
      elif dead_loops > 0:
        failures.append(
            f"[{label}] dead_empty_loops={dead_loops} "
            f"(empty induction-only loop with no payload{dl_fns_s}; "
            f"must be 0 at {gate})"
        )
      # P3-2(e): EXPLAIN lamb_*_jit_batches & jit_compile_ms vs jit_stats cross-check.
      em_c = c.get("explain_materialization") or {}
      if int(em_c.get("files_read", 0)) > 0 and js.get("files_read", 0) > 0:
        ex_stage_batches = (
            int(em_c.get("lamb_fused_jit_batches", 0))
            + int(em_c.get("lamb_select_jit_batches", 0))
            + int(em_c.get("lamb_project_jit_batches", 0))
        )
        ex_by_kind = js.get("executed_by_kind") or {}
        stats_ss_exec = int(ex_by_kind.get("scalar_stage", 0))
        if ex_stage_batches > 0 and stats_ss_exec == 0:
          failures.append(
              f"[{label}] EXPLAIN reports lamb_stage_jit_batches={ex_stage_batches} "
              f"(fused={em_c.get('lamb_fused_jit_batches', 0)}, "
              f"select={em_c.get('lamb_select_jit_batches', 0)}, "
              f"project={em_c.get('lamb_project_jit_batches', 0)}) while "
              f"jit_stats scalar_stage executed=0 (silent Tier C0 fallback / "
              f"fake batch telemetry)"
          )
        stats_tot_ms = float(
            (js.get("compile_ms") or {})
            .get("stages_ms", {})
            .get("total", {})
            .get("sum", 0.0)
        )
        if (
            (em_c.get("jit_compile_ms_seen") or ex_stage_batches > 0)
            and stats_tot_ms > 1.0
            and float(em_c.get("jit_compile_ms", 0.0)) <= 0.0
        ):
          failures.append(
              f"[{label}] EXPLAIN reports jit_compile_ms=0 while jit_stats "
              f"compiled {stats_tot_ms:.2f}ms (unaccounted lazy JIT compile)"
          )

    # P3-2(a),(c),(d): G5 per-module-kind max_fns/mod, all-kind compile_ms
    # ceilings, scalar_stage non-align ptrtoint, and opt-in !alias.scope /
    # NUMERIC ptrtoint gates.
    if g >= 5:
      if max_fns_per_module is None or max_fns_per_module > 0:
        mf_by_kind = c.get("max_fns_per_module_by_kind") or {}
        for kind, default_cap in DEFAULT_MAX_FNS_BY_KIND.items():
          cap = default_cap if max_fns_per_module is None else max_fns_per_module
          mf = int(mf_by_kind.get(kind, 0))
          if mf > cap:
            reason = (
                "split kernels lazily into single-function modules"
                if cap == 1
                else "exceeded per-kind helper cap"
            )
            failures.append(
                f"[{label}] {kind} max_fns/mod={mf} > {cap} ({reason} at {gate})"
            )
      if max_module_compile_ms is None or max_module_compile_ms > 0.0:
        cm_by_kind = js.get("compile_ms_by_kind") or {}
        for kind, cm_k in sorted(cm_by_kind.items()):
          if int(cm_k.get("count", 0)) <= 0:
            continue
          kmax = float(
              (cm_k.get("stages_ms") or {}).get("total", {}).get("max", 0.0)
          )
          if max_module_compile_ms is not None:
            limit_ms = max_module_compile_ms
          elif eff_scope == "jit_test" and kind in DEFAULT_MAX_COMPILE_MS_JIT_TEST_OVERRIDES:
            limit_ms = DEFAULT_MAX_COMPILE_MS_JIT_TEST_OVERRIDES[kind]
          else:
            limit_ms = DEFAULT_MAX_COMPILE_MS_BY_KIND.get(kind, 30.0)
          if kmax > limit_ms:
            failures.append(
                f"[{label}] {kind} compile max={kmax:.2f}ms > "
                f"{limit_ms:.2f}ms "
                f"(per-module compile latency exceeded budget at {gate})"
            )
      # Stack scratch passed to a slice is spilling that the `(%rsp)` ratio
      # cannot see, whatever the suffix of the function that owns it.
      ss_alloca = int(t.get("scalar_stage_alloca", 0))
      if ss_alloca > 0:
        mods_s = _format_fn_list(c.get("scalar_stage_alloca_mods") or [])
        failures.append(
            f"[{label}] scalar_stage alloca_post={ss_alloca} "
            f"(must be 0 in non-Tier-D modules at {gate}, except operand "
            f"arrays of runtime helpers{mods_s})"
        )
      non_align_pti = int(t.get("scalar_stage_non_align_ptrtoint", 0))
      pti_fns_s = _format_fn_list(
          c.get("scalar_stage_non_align_ptrtoint_fns") or []
      )
      if eff_scope == "jit_test":
        if non_align_pti > JIT_TEST_PREEXISTING_NON_NUMERIC_PTRTOINT:
          failures.append(
              f"[{label}] scalar_stage_non_align_ptrtoint={non_align_pti} "
              f"(must be <= {JIT_TEST_PREEXISTING_NON_NUMERIC_PTRTOINT} in "
              f"jit_test at {gate}{pti_fns_s})"
          )
        elif non_align_pti > 0:
          notes.append(
              f"[{label}] noted {non_align_pti} pre-existing non-NUMERIC "
              f"string-handle scalar_stage_non_align_ptrtoint site(s) in "
              f"jit_test (cap={JIT_TEST_PREEXISTING_NON_NUMERIC_PTRTOINT}"
              f"{pti_fns_s})"
          )
      elif non_align_pti > 0:
        failures.append(
            f"[{label}] scalar_stage_non_align_ptrtoint={non_align_pti} "
            f"(non-alignment ptrtoint in non-NUMERIC scalar_stage must be 0 "
            f"at {gate}{pti_fns_s})"
        )
      bc_res = int(t.get("bc_calls_post", 0))
      if bc_res > 0:
        bc_fns_s = _format_fn_list(c.get("bc_unlined_fns") or [])
        failures.append(
            f"[{label}] residual embedded-bitcode helper calls={bc_res} "
            f"(@TinylambBc* must be fully inlined in non-Tier-D modules at "
            f"{gate}{bc_fns_s})"
        )

    if require_ht_window_alias_scope:
      miss_ht = int(t.get("ht_probe_missing_alias_scope_mods", 0))
      miss_win = int(t.get("window_missing_alias_scope_mods", 0))
      if miss_ht + miss_win > 0:
        failures.append(
            f"[{label}] missing !alias.scope metadata on ht_probe={miss_ht} "
            f"window={miss_win} (--require-ht-window-alias-scope)"
        )
    if forbid_numeric_ptrtoint:
      num_pti = int(t.get("scalar_stage_numeric_ptrtoint", 0))
      if num_pti > 0:
        failures.append(
            f"[{label}] scalar_stage_numeric_ptrtoint={num_pti} "
            "(--forbid-numeric-ptrtoint)"
        )

    # Track AVX-512 vpcompress across filter-bearing corpora.
    if eff_scope in ("sql", "jit_test", "all") and c["scalar_stage_files"] > 0 and c["obj_files_parsed"] > 0:
      em_vp = c.get("explain_materialization") or {}
      fused_fr_batches = int(em_vp.get("fused_filter_reduce_batches", 0))
      sel_compactions = int(em_vp.get("selection_compactions", 0))
      select_jit_batches = int(em_vp.get("lamb_select_jit_batches", 0))
      vp_fused_away = (
          not require_vpcompress
          and t["vpcompress"] == 0
          and int(t.get("compressstore_post", 0)) == 0
          and int(em_vp.get("files_read", 0)) > 0
          and fused_fr_batches > 0
          and sel_compactions == 0
          and select_jit_batches == 0
      )
      if vp_fused_away:
        notes.append(
            f"[{label}] skipped vpcompress>0 requirement: "
            f"fused_filter_reduce_batches={fused_fr_batches} with "
            f"selection_compactions=0, lamb_select_jit_batches=0, "
            f"compressstore_post=0"
        )
      else:
        if c["has_avx512f"] or require_vpcompress:
          any_avx512_filter = True
        total_vpcompress += t["vpcompress"]

  # 14. Stage 3 LambLoop gates (F1/F2/L7 join probe/build, C3/S1-S5 encoded
  #   reads, C4 narrow lanes, F5 window stage, K15 sort/TopN stage, and
  #   zero C++ `ProbeFlatAoS16Batch` hot-path fallback on EXPLAIN ANALYZE):
  ht_fns = ht_rows = ht_mods = ht_max_fns_per_mod = narrow_mods = 0
  ht_compile_count = 0
  ht_compile_max_ms = 0.0
  enc_mods = win_mods = sort_mods = 0
  explain_files = explain_probe_llvm_rows = explain_probe_cpp_fb_rows = 0
  for label, c in sorted(corpora.items()):
    t = c["totals"]
    ht_mods += int(t.get("ht_probe_modules", 0))
    ht_fns += int(t.get("ht_probe_fns", 0))
    ht_rows += int(t.get("ht_probe_rows_executed", 0))
    mod_max_fns = int(t.get("ht_probe_max_fns_per_module", 0))
    ht_max_fns_per_mod = max(ht_max_fns_per_mod, mod_max_fns)
    ht_cm = (c.get("jit_stats") or {}).get("ht_probe_compile_ms") or {}
    if int(ht_cm.get("count", 0)) > 0:
      ht_compile_count += int(ht_cm["count"])
      mod_max_ms = float(ht_cm.get("stages_ms", {}).get("total", {}).get("max", 0.0))
      ht_compile_max_ms = max(ht_compile_max_ms, mod_max_ms)
      if (g >= 5 or require_lazy_ht_probe) and max_ht_probe_compile_ms > 0.0:
        if mod_max_ms > max_ht_probe_compile_ms:
          failures.append(
              f"[{label}] ht_probe compile max={mod_max_ms:.2f}ms > "
              f"{max_ht_probe_compile_ms:.2f}ms "
              "(per-layout lazy JitHtProbeStage compile latency exceeded budget)"
          )
    if require_lazy_ht_probe and mod_max_fns > 1:
      failures.append(
          f"[{label}] ht_probe_max_fns_per_module={mod_max_fns} > 1 "
          "(--require-lazy-ht-probe: each JitHtProbeStage module must compile "
          "a single lazily requested layout)"
      )
    narrow_mods += int(t.get("narrow_lane_modules", 0))
    enc_mods += int(t.get("encoded_read_modules", 0))
    win_mods += int(t.get("window_stage_modules", 0))
    sort_mods += int(t.get("sort_stage_modules", 0))
    em = c.get("explain_materialization") or {}
    explain_files += int(em.get("files_read", 0))
    explain_probe_llvm_rows += int(em.get("ht_probe_llvm_rows", 0))
    explain_probe_cpp_fb_rows += int(em.get("ht_probe_cpp_fallback_rows", 0))
    if g >= 1 and int(t.get("ht_probe_fns", 0)) > 0:
      pf_req = int(t.get("ht_probe_prefetch_req_fns", t["ht_probe_fns"]))
      missing_pf = max(0, pf_req - int(t.get("ht_probe_prefetch_fns", 0)))
      if missing_pf > 0:
        failures.append(
            f"[{label}] ht_probe fns without llvm.prefetch={missing_pf} "
            f"(L7 group/rolling prefetch must be present at {gate})"
        )
      if int(t.get("ht_probe_helper_calls", 0)) > 0:
        failures.append(
            f"[{label}] ht_probe helper calls={t['ht_probe_helper_calls']} "
            f"(probe loop must be fully inlined at {gate})"
        )
  if require_ht_probe and (ht_fns == 0 or ht_rows == 0):
    failures.append(
        f"compiled ht_probe fns={ht_fns} executed_rows={ht_rows} "
        "(--require-ht-probe: the LLVM probe stage must replace the C++ hot loop)"
    )
  if require_lazy_ht_probe:
    if ht_mods == 0 or ht_fns == 0:
      failures.append(
          f"ht_probe_modules={ht_mods} ht_probe_fns={ht_fns} "
          "(--require-lazy-ht-probe: no lazy single-function ht_probe module emitted)"
      )
    elif max_ht_probe_compile_ms > 0.0 and ht_compile_count == 0:
      failures.append(
          "ht_probe_compile_ms count=0 "
          "(--require-lazy-ht-probe requires jit_stats compile_us for ht_probe kernels)"
      )
  if require_narrow_lanes and narrow_mods == 0:
    failures.append(
        "narrow_lane_modules=0 (--require-narrow-lanes: no <N x i8/i16/i32> "
        "lanes kept in-loop)"
    )
  if require_encoded_reads and enc_mods == 0:
    failures.append(
        "encoded_read_modules=0 (--require-encoded-reads: no encoded-domain "
        "LambLoop modules emitted)"
    )
  if require_filter_reduce_fusion:
    fused_filter_batches = sum(
        int((c.get("explain_materialization") or {}).get(
            "fused_filter_reduce_batches", 0))
        for c in corpora.values()
    )
    if explain_files == 0:
      failures.append(
          "explain_files=0 (--require-filter-reduce-fusion requires "
          "--explain-log)"
      )
    elif fused_filter_batches == 0:
      failures.append(
          "fused_filter_reduce_batches=0 (--require-filter-reduce-fusion: no "
          "FilterOp predicate ran inside the ungrouped reduce kernel)"
      )
  if require_window_stage and win_mods == 0:
    failures.append(
        "window_stage_modules=0 (--require-window-stage: no compiled Window "
        "stage modules emitted)"
    )
  if require_sort_stage and sort_mods == 0:
    failures.append(
        "sort_stage_modules=0 (--require-sort-stage: no compiled Sort/TopN "
        "stage modules emitted)"
    )
  if require_zero_probe_fallback:
    if explain_files == 0:
      failures.append(
          "explain_files=0 (--require-zero-probe-fallback requires --explain-log)"
      )
    elif explain_probe_cpp_fb_rows > 0 or explain_probe_llvm_rows == 0:
      failures.append(
          f"explain ht_probe_llvm_rows={explain_probe_llvm_rows} "
          f"ht_probe_cpp_fallback_rows={explain_probe_cpp_fb_rows} "
          "(--require-zero-probe-fallback: ProbeFlatAoS16Batch hot-path calls "
          "must be 0 and LLVM probe rows > 0)"
      )

  # 11. vpcompress on AVX-512 filter: required at G1+.
  if g >= 1 and (any_avx512_filter or require_vpcompress) and total_vpcompress == 0:
    failures.append(
        f"vpcompress instructions=0 across AVX-512 scalar_stage objects (must be > 0 at {gate})"
    )

  if "const_div" not in corpora and scope != "const_div" and g >= 1:
    notes.append(
        "no dedicated const_div= dump dir supplied; only literal-RHS IR "
        "const-div idiv was checked (pass --dump-dir const_div=<q3_dir> for "
        "kFrameSlot const-div/pow2-mod)"
    )

  # 12. MemoryEffects::unknown (source scan): monotonic at G0, 0 at G1+.
  if mem_effects is not None:
    cur_me = int(mem_effects["total"])
    cur_unj = int(mem_effects["unjustified"])
    base_me = (baseline or {}).get("memory_effects_unknown", {})
    if g >= 1:
      if cur_unj > 0:
        failures.append(
            f"MemoryEffects::unknown unjustified={cur_unj} (total={cur_me}; "
            f"must be 0 at {gate})"
        )
    elif isinstance(base_me, dict) and "total" in base_me:
      if cur_me > int(base_me["total"]):
        failures.append(
            f"MemoryEffects::unknown regressed: {base_me['total']} -> {cur_me}"
        )

  return failures, notes


def _parse_dump_dir_arg(raw: str) -> tuple[str, Path]:
  if "=" in raw:
    label, path_s = raw.split("=", 1)
    if label and not Path(raw).exists():
      return label.strip(), Path(path_s)
  return "default", Path(raw)


def _find_tool(explicit: str | None, candidates: tuple[str, ...]) -> str | None:
  if explicit:
    return explicit if (Path(explicit).is_file() or shutil.which(explicit)) else None
  for cand in candidates:
    found = shutil.which(cand)
    if found:
      return found
  return None


def format_summary(report: dict[str, Any]) -> str:
  lines: list[str] = []
  gate = report.get("gate") or "report-only"
  status = "PASS" if report["ok"] else "FAIL"
  me = report.get("memory_effects_unknown")
  me_s = f" | MemoryEffects::unknown={me['total']}" if me is not None else ""
  lines.append(f"jit-ir-gate [{gate}] {status}{me_s}")
  for label, c in sorted(report["corpora"].items()):
    t = c["totals"]
    js = c["jit_stats"]
    vp = f"{c['scalar_stage_vec_pct']:.1f}%" if c["scalar_stage_vec_pct"] is not None else "n/a"
    tier_d_objs = int(t.get("tier_d_obj_files", 0))
    if tier_d_objs > 0:
      non_d = c.get("hot_rsp_ratio_non_tier_d")
      td_r = c.get("tier_d_hot_rsp_ratio")
      all_r = c["hot_rsp_ratio"]
      non_d_s = f"{non_d * 100:.1f}%" if non_d is not None else "n/a"
      td_s = f"{td_r * 100:.1f}%" if td_r is not None else "n/a"
      all_s = f"{all_r * 100:.1f}%" if all_r is not None else "n/a"
      rsp = f"{non_d_s} rsp_tier_d={td_s}(obj={tier_d_objs}) rsp_all={all_s}"
    else:
      rsp = f"{c['hot_rsp_ratio'] * 100:.1f}%" if c["hot_rsp_ratio"] is not None else "n/a"
    dead = (
        f"{js['dead_compile_count']}/{js['kernel_records']}"
        if js["files_read"] > 0
        else "no-stats"
    )
    simd_row_pct = c.get("simd_executed_row_pct")
    simd_row_s = f"{simd_row_pct:.1f}%" if simd_row_pct is not None else "n/a"
    so_rate = c.get("stage_opt_fire_rate")
    so_rate_s = f"{so_rate:.2f}" if so_rate is not None else "n/a"
    enc_stage_n = int(c.get("encoded_stage_files", 0))
    if enc_stage_n > 0:
      so_rate_s = f"{so_rate_s}(enc={enc_stage_n})"
    mat_pp = c.get("materialization_boundaries_per_pipeline")
    mat_pp_s = f"{mat_pp:.2f}" if mat_pp is not None else "n/a"
    em = c.get("explain_materialization") or {}
    probe_ex_s = ""
    if int(em.get("files_read", 0)) > 0:
      probe_ex_s = (
          f" probe_explain=llvm:{int(em.get('ht_probe_llvm_rows', 0))}/"
          f"cpp_fb:{int(em.get('ht_probe_cpp_fallback_rows', 0))}"
      )
      s4_parts: list[str] = []
      if int(em.get("fused_filter_reduce_batches", 0)) > 0:
        s4_parts.append(
            f"filter_reduce:{int(em['fused_filter_reduce_batches'])}"
        )
      if int(em.get("fanout_groups", 0)) > 0:
        s4_parts.append(
            f"fanout:{int(em['fanout_groups'])}/{int(em.get('fanout_branches', 0))}"
        )
      if int(em.get("morsel_refill_flushes", 0)) > 0:
        s4_parts.append(
            f"refill:{int(em['morsel_refill_flushes'])}/"
            f"{int(em.get('morsel_refill_tiles_coalesced', 0))}"
        )
      if int(em.get("partition_chains_wired", 0)) > 0:
        s4_parts.append(
            f"pchain:{int(em['partition_chains_wired'])}/"
            f"{int(em.get('partition_chain_partitions', 0))}"
        )
      if s4_parts:
        probe_ex_s += " stage4=" + ",".join(s4_parts)
    lines.append(
        f"  [{label}] mods={t['modules']} obj={c['obj_files_parsed']} "
        f"ss_vec={vp} ({c['scalar_stage_vec_files']}/{c['scalar_stage_files']}) "
        f"simd_rows={simd_row_s} "
        f"ga_simd={c['group_agg_simd_files']}/{c['group_agg_files']} "
        f"ga_single_simd={c.get('group_agg_single_simd_files', 0)}/"
        f"{c.get('group_agg_single_files', 0)} "
        f"dead={dead} fmf={t['fmf_violations']} "
        f"inttoptr={t['inttoptr_pre']}/{t['inttoptr_post']} "
        f"bm_scan={t['bm_scan_labels']}(b={t['bm_scan_b']}) "
        f"null_rmw={t['null_rmw_hot']} "
        f"deref={t['deref_pre']}->{t['deref_post']}(drop={t['deref_drop']}) "
        f"ltext={t['ltext_files']} movabs_reloc={t['movabs_relocs']} "
        f"rsp={rsp} idiv={t['idiv']} vpcompress={t['vpcompress']} "
        f"no_licm={t.get('no_licm_fn_count', 0)} "
        f"alloca={t.get('non_tier_d_alloca', 0)}"
        f"(ss={t.get('scalar_stage_alloca', 0)}) "
        f"vol_loads={t.get('hot_loop_volatile_loads', 0)} "
        f"inv_reload={t.get('hot_loop_invariant_reloads_stage', t.get('hot_loop_invariant_reloads', 0))}/"
        f"{t.get('hot_loop_invariant_reloads', 0)} "
        f"nn_memset={t.get('not_null_memset_count', 0)} "
        f"rsel_fb={t.get('reduce_sel_scalar_fallback_count', 0)} "
        f"stage_opt_rate={so_rate_s} mat_bounds={mat_pp_s} "
        f"ht_probe={t.get('ht_probe_fns', 0)}(pf={t.get('ht_probe_prefetch_fns', 0)},"
        f"rows={t.get('ht_probe_rows_executed', 0)}) "
        f"enc_mods={t.get('encoded_read_modules', 0)} "
        f"win_mods={t.get('window_stage_modules', 0)} "
        f"sort_mods={t.get('sort_stage_modules', 0)} "
        f"narrow_mods={t.get('narrow_lane_modules', 0)} "
        f"dead_loops={t.get('dead_empty_loops', 0)} "
        f"pti={t.get('scalar_stage_non_align_ptrtoint', 0)}"
        f"(num={t.get('scalar_stage_numeric_ptrtoint', 0)})"
        + (
            f" bc_inl={t.get('bc_calls_inlined', 0)}"
            f"(res={t.get('bc_calls_post', 0)})"
            if int(t.get("bc_calls_pre", 0)) > 0
            or int(t.get("bc_calls_post", 0)) > 0
            else ""
        )
        + f"{probe_ex_s}"
    )
    mf_by_kind = c.get("max_fns_per_module_by_kind") or {}
    cm_by_kind = js.get("compile_ms_by_kind") or {}
    if mf_by_kind or cm_by_kind:
      kind_parts: list[str] = []
      for k in sorted(set(mf_by_kind) | set(cm_by_kind)):
        mf = mf_by_kind.get(k)
        cmk = cm_by_kind.get(k, {})
        kmax = (cmk.get("stages_ms") or {}).get("total", {}).get("max")
        bits: list[str] = []
        if mf is not None:
          bits.append(f"fns<={mf}")
        if kmax is not None and cmk.get("count", 0) > 0:
          bits.append(f"max={kmax:.1f}ms")
        if bits:
          kind_parts.append(f"{k}({','.join(bits)})")
      ht_as = int(t.get("ht_probe_alias_scope_mods", 0))
      ht_tot = ht_as + int(t.get("ht_probe_missing_alias_scope_mods", 0))
      win_as = int(t.get("window_alias_scope_mods", 0))
      win_tot = win_as + int(t.get("window_missing_alias_scope_mods", 0))
      as_bits: list[str] = []
      if ht_tot > 0:
        as_bits.append(f"ht={ht_as}/{ht_tot}")
      if win_tot > 0:
        as_bits.append(f"win={win_as}/{win_tot}")
      as_s = f" alias_scope[{','.join(as_bits)}]" if as_bits else ""
      if kind_parts or as_s:
        lines.append(f"    by_kind: {' '.join(kind_parts)}{as_s}")
    cm = js.get("compile_ms", {})
    if cm.get("count", 0) > 0:
      st = cm["stages_ms"]
      parts = " ".join(
          f"{k}={st[k]['p50']:.2f}ms({st[k]['pct_of_total']:.0f}%)"
          for k in COMPILE_STAGES[:-1]
      )
      lines.append(
          f"    compile_ms (n={cm['count']}, total p50={st['total']['p50']:.2f}ms "
          f"p90={st['total']['p90']:.2f}ms): {parts}"
      )
    ht_cm = js.get("ht_probe_compile_ms", {})
    if ht_cm.get("count", 0) > 0:
      ht_st = ht_cm["stages_ms"]["total"]
      lines.append(
          f"    ht_probe_compile_ms (n={ht_cm['count']}, "
          f"p50={ht_st['p50']:.2f}ms p90={ht_st['p90']:.2f}ms "
          f"max={ht_st['max']:.2f}ms, "
          f"max_fns/mod={t.get('ht_probe_max_fns_per_module', 0)})"
      )
  for note in report.get("notes", []):
    lines.append(f"  note: {note}")
  for err in report.get("failures", []):
    lines.append(f"  FAIL: {err}")
  return "\n".join(lines)


# ---------------------------------------------------------------------------
# Scale-Up Phase 0 diagnostics (report-only unless --strict-scale-up)
# ---------------------------------------------------------------------------


def _count_volatile_loads_in_fn(body: str) -> dict[str, int]:
  """Count total and in-loop `load volatile` instructions in a function body.

  Strips `;` comments and inspects all natural loops returned by
  `_find_hot_loops` (including conditional blocks inside those loops).
  """
  blocks = _split_basic_blocks(body)
  loops, _dom = _find_hot_loops(blocks)
  in_loop_bbs: set[int] = set().union(*(lset for _h, _l, lset in loops))
  total = 0
  in_loops = 0
  for idx, (_lbl, lines) in enumerate(blocks):
    hits = sum(
        bool(_LOAD_VOLATILE_RE.search(ln.split(";", 1)[0])) for ln in lines
    )
    total += hits
    if idx in in_loop_bbs:
      in_loops += hits
  return {"total": total, "in_loops": in_loops}


def _find_matching_paren(text: str, open_idx: int) -> int:
  """Return index of matching ')' for text[open_idx] == '(', or -1."""
  depth = 0
  in_quote = False
  escaped = False
  for i in range(open_idx, len(text)):
    ch = text[i]
    if in_quote:
      if escaped:
        escaped = False
      elif ch == "\\":
        escaped = True
      elif ch == '"':
        in_quote = False
      continue
    if ch == '"':
      in_quote = True
    elif ch == "(":
      depth += 1
    elif ch == ")":
      depth -= 1
      if depth == 0:
        return i
  return -1


def _strip_operand_bundles_and_quotes(text: str) -> str:
  """Remove `[ ... ]` operand bundles and quoted string literals."""
  out: list[str] = []
  i = 0
  n = len(text)
  while i < n:
    ch = text[i]
    if ch == '"':
      i += 1
      while i < n:
        if text[i] == "\\":
          i += 2
          continue
        if text[i] == '"':
          i += 1
          break
        i += 1
      out.append(" ")
      continue
    if ch == "[":
      depth = 1
      i += 1
      in_q = False
      esc = False
      while i < n and depth > 0:
        c = text[i]
        if in_q:
          if esc:
            esc = False
          elif c == "\\":
            esc = True
          elif c == '"':
            in_q = False
        elif c == '"':
          in_q = True
        elif c == "[":
          depth += 1
        elif c == "]":
          depth -= 1
        i += 1
      out.append(" ")
      continue
    out.append(ch)
    i += 1
  return "".join(out)


def _extract_call_fn_attrs(suffix: str) -> str:
  """Extract the call-site fn-attr span after ')' before labels/metadata."""
  cleaned = _strip_operand_bundles_and_quotes(suffix)
  cut_m = _CALL_SUFFIX_CUT_RE.search(cleaned)
  return cleaned[: cut_m.start()] if cut_m else cleaned


def _parse_attr_group_bodies(ir: str) -> dict[str, str]:
  """Parse comment- and quote-stripped `attributes #N = { ... }` bodies."""
  groups: dict[str, str] = {}
  for raw in ir.splitlines():
    code = raw.split(";", 1)[0].strip()
    am = _ATTR_GROUP_DEF_RE.match(code)
    if am:
      groups[am.group(1)] = _QUOTED_STR_RE.sub(" ", am.group(2))
  return groups


def _is_cold_preserve_most_helper(
    hdr: str, attr_groups: dict[str, str]
) -> bool:
  """Return True iff `hdr` defines an `internal preserve_mostcc` cold noinline fn."""
  code_hdr = _QUOTED_STR_RE.sub(" ", hdr.split(";", 1)[0])
  at_idx = code_hdr.find("@")
  if at_idx < 0:
    return False
  sig_prefix = code_hdr[:at_idx]
  if not (
      re.search(r"\binternal\b", sig_prefix)
      and re.search(r"\bpreserve_mostcc\b", sig_prefix)
  ):
    return False
  open_idx = code_hdr.find("(", at_idx)
  if open_idx < 0:
    return False
  close_idx = _find_matching_paren(code_hdr, open_idx)
  if close_idx < 0:
    return False
  tail = code_hdr[close_idx + 1:]
  combined = tail + " " + " ".join(
      attr_groups.get(g, "") for g in _ATTR_GROUP_REF_RE.findall(tail)
  )
  return bool(
      _COLD_ATTR_RE.search(combined) and _NOINLINE_ATTR_RE.search(combined)
  )


def _count_disallowed_ht_probe_calls(
    body: str, cold_preserve_most_fn_names: set[str]
) -> int:
  """Count non-intrinsic calls in an `ht_probe` fn excluding verified cold helpers.

  A call is exempted only if:
    - its callee is a defined (not merely declared) function in the same module
      already verified by `_is_cold_preserve_most_helper` (`internal` +
      `preserve_mostcc` + `cold` + `noinline`),
    - the call site uses `preserve_mostcc` (catching calling-convention
      mismatches), and
    - the callee token is immediately followed by `(`.
  All external, warm, non-`preserve_mostcc`, or malformed calls are counted.
  """
  count = 0
  for raw in body.splitlines():
    code = raw.split(";", 1)[0]
    for m in _NON_INTRINSIC_CALL_RE.finditer(code):
      cm = _NON_INTRINSIC_CALLEE_RE.match(code, m.start())
      if not cm:
        count += 1
        continue
      call_prefix = cm.group(1)
      callee = cm.group(2) or cm.group(3)
      after = code[cm.end():].lstrip()
      if (
          callee in cold_preserve_most_fn_names
          and after.startswith("(")
          and re.search(r"\bpreserve_mostcc\b", call_prefix)
      ):
        continue
      count += 1
  return count


def _parse_module_fn_attrs(post_ir: str) -> tuple[set[str], set[str]]:
  """Parse non-clobbering `#N` attribute groups and direct callees from IR."""
  non_clobber_groups: set[str] = set()
  pending_callees: list[tuple[str, str]] = []
  for raw in post_ir.splitlines():
    code = raw.split(";", 1)[0].strip()
    if not code:
      continue
    am = _ATTR_GROUP_DEF_RE.match(code)
    if am:
      body_no_q = _QUOTED_STR_RE.sub(" ", am.group(2))
      if _READONLY_CALL_ATTR_RE.search(body_no_q):
        non_clobber_groups.add(am.group(1))
      continue
    if _DECLARE_OR_DEFINE_RE.match(code):
      cm = _CALLEE_NAME_DEF_RE.search(code)
      if not cm:
        continue
      open_idx = cm.end() - 1
      close_idx = _find_matching_paren(code, open_idx)
      if close_idx < 0:
        continue
      tail = code[close_idx + 1:].split("{", 1)[0]
      tail_no_q = _QUOTED_STR_RE.sub(" ", tail)
      pending_callees.append((cm.group(1), tail_no_q))

  non_clobber_callees: set[str] = set()
  for callee, tail_no_q in pending_callees:
    if _READONLY_CALL_ATTR_RE.search(tail_no_q):
      non_clobber_callees.add(callee)
      continue
    if any(g in non_clobber_groups for g in _ATTR_GROUP_REF_RE.findall(tail_no_q)):
      non_clobber_callees.add(callee)
  return non_clobber_callees, non_clobber_groups


def _is_clobbering_call(
    code: str,
    *,
    non_clobbering_callees: frozenset[str] | set[str] = frozenset(),
    non_clobbering_attr_groups: frozenset[str] | set[str] = frozenset(),
) -> bool:
  """Return True if a call/invoke instruction may clobber readable memory.

  Exempts `_SAFE_INTRINSIC_CALLEE_RE`, direct callees whose `declare`/`define`
  proves `readonly`/`readnone`/`memory(none|read|...)`, and call-site fn-attrs
  or `#N` attribute groups (strictly after `)` and before `to`/`unwind` labels,
  operand bundles, quoted strings, and metadata).
  """
  m = _CALL_INST_RE.match(code)
  if not m:
    return False
  callee_m = _CALL_CALLEE_RE.search(code, m.end())
  if not callee_m:
    return True
  callee = callee_m.group(1)
  if _SAFE_INTRINSIC_CALLEE_RE.match(callee):
    return False
  if callee.startswith("@") and callee in non_clobbering_callees:
    return False
  open_idx = callee_m.end() - 1
  if open_idx < 0 or code[open_idx] != "(":
    return True
  close_idx = _find_matching_paren(code, open_idx)
  if close_idx < 0:
    return True
  fn_attrs = _extract_call_fn_attrs(code[close_idx + 1:])
  if _READONLY_CALL_ATTR_RE.search(fn_attrs):
    return False
  if any(
      g in non_clobbering_attr_groups for g in _ATTR_GROUP_REF_RE.findall(fn_attrs)
  ):
    return False
  return True


def _find_unhoisted_descriptor_loads(
    hdr: str,
    body: str,
    *,
    non_clobbering_callees: frozenset[str] | set[str] = frozenset(),
    non_clobbering_attr_groups: frozenset[str] | set[str] = frozenset(),
) -> dict[str, Any]:
  """Find unhoisted descriptor/runtime-struct loads inside natural loops.

  Matching rule (grounded in tinylamb's dumped LLVM IR):
    1. Seed `readonly_roots` with pointer parameters carrying the `readonly`
       attribute in the function `define` header, and `noalias_readonly_roots`
       with those also carrying `noalias`.
    2. Track constant-offset GEP chains (`%p = getelementptr ..., ptr %b,
       iN <const>...`), pointer casts (`bitcast`/`addrspacecast`), and
       non-volatile, non-atomic loads (`%v = load ..., ptr %p`) across the
       function. Variable-indexed array/table loads are excluded as candidate
       descriptor loads.
    3. For every natural loop, collect SSA defs, mutating external
       `call`/`invoke` presence (using call-site fn-attrs, `#N` groups, callee
       `declare`/`define` attrs, and `_SAFE_INTRINSIC_CALLEE_RE`), same-object
       `written_obj_roots` (cycle-safe `gep` const/var, `phi`/`select` merges,
       `bitcast`/`addrspacecast` — never crossing `load` into `%desc`), and
       separate `written_indirect_slots` for stores through loaded pointers.
    4. Flag every non-volatile, non-atomic `load` inside the loop whose pointer
       operand traces through constant-offset GEPs, pointer casts, and prior
       loads back to a `readonly` root parameter. Loads carrying
       `!invariant.load` remain immune to call/store clobbering. Direct 0-hop
       loads from `noalias_readonly_roots` are immune to `by_call` (per LLVM
       LangRef) and are never poisoned by stores through loaded pointers.
       Otherwise loads aliased by a store or clobbered by a mutating call are
       counted separately under `clobbered_or_aliased` (`clobbered_by_call` /
       `aliased_by_store`) instead of falsely flagged as unhoisted readonly
       descriptor loads.
  """
  empty: dict[str, Any] = {
      "total": 0,
      "dominates_latch": 0,
      "conditional_in_loop": 0,
      "in_cold_bb": 0,
      "clobbered_or_aliased": 0,
      "clobbered_by_call": 0,
      "aliased_by_store": 0,
      "samples": [],
  }
  blocks = _split_basic_blocks(body)
  if not blocks:
    return empty
  lp = hdr.find("(")
  rp = hdr.rfind(")")
  param_str = hdr[lp + 1:rp] if (lp >= 0 and rp > lp) else ""
  readonly_roots: set[str] = set(_READONLY_PARAM_RE.findall(param_str))
  if not readonly_roots:
    return empty
  noalias_readonly_roots: set[str] = set(
      _NOALIAS_READONLY_PARAM_RE.findall(param_str)
  )

  gep_parent: dict[str, str] = {}
  gep_i8_off: dict[str, tuple[str, int]] = {}
  cast_parent: dict[str, str] = {}
  load_src: dict[str, str] = {}
  all_load_src: dict[str, str] = {}
  obj_alias_parents: dict[str, list[str]] = defaultdict(list)
  for _lbl, lines in blocks:
    for ln in lines:
      code = ln.split(";", 1)[0]
      gi8 = _GEP_I8_CONST_RE.match(code)
      if gi8:
        gep_i8_off[gi8.group(1)] = (gi8.group(2), int(gi8.group(3)))
      gm = _GEP_CONST_RE.match(code)
      if gm:
        gep_parent[gm.group(1)] = gm.group(2)
        obj_alias_parents[gm.group(1)].append(gm.group(2))
        continue
      gam = _GEP_ANY_RE.match(code)
      if gam:
        obj_alias_parents[gam.group(1)].append(gam.group(2))
        continue
      cm = _PTR_CAST_RE.match(code)
      if cm:
        cast_parent[cm.group(1)] = cm.group(2)
        obj_alias_parents[cm.group(1)].append(cm.group(2))
        continue
      pm = _PHI_PTR_RE.match(code)
      if pm:
        dst = pm.group(1)
        for val_expr in _PHI_INCOMING_VAL_RE.findall(pm.group(2)):
          obj_alias_parents[dst].extend(_SSA_NAME_RE.findall(val_expr))
        continue
      slm = _SELECT_PTR_RE.match(code)
      if slm:
        dst = slm.group(1)
        for op in (slm.group(2), slm.group(3)):
          obj_alias_parents[dst].extend(_SSA_NAME_RE.findall(op))
        continue
      lm = _LOAD_INST_RE.match(code)
      if lm:
        load_src[lm.group(1)] = lm.group(2)
        all_load_src[lm.group(1)] = lm.group(2)
        continue
      lam = _LOAD_ANY_INST_RE.match(code)
      if lam:
        all_load_src[lam.group(1)] = lam.group(2)

  def _trace_obj_roots(start: str) -> set[str]:
    visited: set[str] = set()
    stack = [start]
    while stack:
      cur = stack.pop()
      if cur in visited:
        continue
      visited.add(cur)
      for par in obj_alias_parents.get(cur, ()):
        if par not in visited:
          stack.append(par)
    return visited

  def _root_ptr(var: str) -> str:
    seen: set[str] = set()
    cur = var
    while cur not in seen:
      seen.add(cur)
      if cur in gep_parent:
        cur = gep_parent[cur]
        continue
      if cur in cast_parent:
        cur = cast_parent[cur]
        continue
      break
    return cur

  def _slot_key(slot_ptr: str) -> tuple[str, int | None]:
    """Return `(base_obj, byte_offset_or_None)` for a loaded-pointer slot."""
    seen: set[str] = set()
    cur = slot_ptr
    total_off = 0
    exact = True
    while cur not in seen:
      seen.add(cur)
      if cur in gep_i8_off:
        par, off = gep_i8_off[cur]
        total_off += off
        cur = par
        continue
      if cur in cast_parent:
        cur = cast_parent[cur]
        continue
      if cur in gep_parent:
        exact = False
        cur = gep_parent[cur]
        continue
      break
    return (cur, total_off if exact else None)

  def _slot_matches_written(
      slot_ptr: str, written_slots: set[tuple[str, int | None]]
  ) -> bool:
    base, off = _slot_key(slot_ptr)
    if (base, None) in written_slots:
      return True
    if off is None:
      return any(wb == base for wb, _wo in written_slots)
    return (base, off) in written_slots

  def _readonly_chain_info(var: str) -> tuple[bool, str, int]:
    seen: set[str] = set()
    cur = var
    hops = 0
    while cur not in seen:
      seen.add(cur)
      r = _root_ptr(cur)
      if r in readonly_roots:
        return True, r, hops
      if r in load_src:
        cur = load_src[r]
        hops += 1
        continue
      break
    return False, "", 0

  loops_with_latch, dom = _find_hot_loops(blocks)
  if not loops_with_latch:
    return empty

  # Track per-block worst classification if a block belongs to nested loops.
  hits: dict[tuple[int, str], dict[str, Any]] = {}
  clobbered: dict[tuple[int, str], dict[str, bool]] = {}
  for header, latch, lset in loops_with_latch:
    written_obj_roots: set[str] = set()
    written_indirect_slots: set[tuple[str, int | None]] = set()
    loop_defs: set[str] = set()
    has_ext_call = False
    for bidx in lset:
      for ln in blocks[bidx][1]:
        code = ln.split(";", 1)[0]
        dm = _SSA_DEF_RE.match(code)
        if dm:
          loop_defs.add(dm.group(1))
        sm = _STORE_ANY_PTR_RE.match(code)
        if sm:
          store_roots = _trace_obj_roots(sm.group(1))
          written_obj_roots.update(store_roots)
          for sr in store_roots:
            if sr in all_load_src:
              written_indirect_slots.add(_slot_key(all_load_src[sr]))
        if not has_ext_call and _is_clobbering_call(
            code,
            non_clobbering_callees=non_clobbering_callees,
            non_clobbering_attr_groups=non_clobbering_attr_groups,
        ):
          has_ext_call = True

    latch_dom = dom.get(latch, set())
    hdr_lbl = blocks[header][0]
    for bidx in lset:
      lbl, lines = blocks[bidx]
      dom_latch = bidx in latch_dom
      is_cold = bool(_COLD_LOOP_BB_RE.match(lbl))
      for ln in lines:
        code = ln.split(";", 1)[0]
        lm = _LOAD_INST_RE.match(code)
        if not lm:
          continue
        dst, ptr = lm.group(1), lm.group(2)
        root = _root_ptr(ptr)
        # Reject loads from variable-indexed pointers computed inside the loop.
        if (
            ptr in loop_defs
            and ptr not in gep_parent
            and ptr not in cast_parent
            and ptr not in load_src
        ):
          continue
        if ptr in loop_defs and root in loop_defs and root not in load_src:
          continue
        is_ro, ro_root, hops = _readonly_chain_info(ptr)
        if not is_ro:
          continue
        is_invariant = bool(_INVARIANT_LOAD_MD_RE.search(code))
        key = (bidx, dst)
        if not is_invariant:
          by_store = bool(_trace_obj_roots(ptr) & written_obj_roots)
          if not by_store and hops >= 1:
            seen_h: set[str] = set()
            cur_p = ptr
            while cur_p not in seen_h:
              seen_h.add(cur_p)
              hr = _root_ptr(cur_p)
              if hr in load_src:
                slot_p = load_src[hr]
                if (
                    _trace_obj_roots(slot_p) & written_obj_roots
                    or _slot_matches_written(slot_p, written_indirect_slots)
                ):
                  by_store = True
                  break
                cur_p = slot_p
                continue
              break
          by_call = has_ext_call and not (
              hops == 0 and ro_root in noalias_readonly_roots
          )
          if by_store or by_call:
            prev_c = clobbered.get(key)
            if prev_c is None:
              clobbered[key] = {"by_store": by_store, "by_call": by_call}
            else:
              prev_c["by_store"] = prev_c["by_store"] or by_store
              prev_c["by_call"] = prev_c["by_call"] or by_call
            continue
        prev = hits.get(key)
        if prev is None:
          hits[key] = {
              "loop": hdr_lbl,
              "bb": lbl,
              "dst": dst,
              "ptr": ptr,
              "dominates_latch": dom_latch,
              "in_cold_bb": is_cold,
          }
        elif dom_latch:
          prev["dominates_latch"] = True

  clobbered_only = {k: v for k, v in clobbered.items() if k not in hits}
  if not hits and not clobbered_only:
    return empty
  dom_count = sum(1 for h in hits.values() if h["dominates_latch"])
  cond_count = len(hits) - dom_count
  cold_count = sum(1 for h in hits.values() if h["in_cold_bb"])
  return {
      "total": len(hits),
      "dominates_latch": dom_count,
      "conditional_in_loop": cond_count,
      "in_cold_bb": cold_count,
      "clobbered_or_aliased": len(clobbered_only),
      "clobbered_by_call": sum(
          1 for c in clobbered_only.values() if c["by_call"]
      ),
      "aliased_by_store": sum(
          1 for c in clobbered_only.values() if c["by_store"]
      ),
      "samples": [
          f"{h['loop']}/{h['bb']}:{h['dst']}=load({h['ptr']})"
          for h in sorted(
              hits.values(), key=lambda x: (x["loop"], x["bb"], x["dst"])
          )[:8]
      ],
  }


def _strip_ir_comments_and_strings(ir: str) -> str:
  """Remove LLVM IR comments and string literal contents for token scanning."""
  return _IR_STR_OR_COMMENT_RE.sub(
      lambda m: '""' if m.group(0).startswith('"') else "", ir
  )


def _collect_loop_md_ids(post_ir: str, marker_re: re.Pattern[str]) -> set[str]:
  """Return `!llvm.loop` metadata node IDs that transitively cite `marker_re`."""
  parents: dict[str, set[str]] = defaultdict(set)
  matched: set[str] = set()
  for raw in post_ir.splitlines():
    if not raw.startswith("!"):
      continue
    # Strip trailing `;` comment outside quoted strings.
    code = _IR_STR_OR_COMMENT_RE.sub(
        lambda m: m.group(0) if m.group(0).startswith('"') else "", raw
    )
    m = _IR_MD_DEF_RE.match(code)
    if not m:
      continue
    node_id, body = m.group(1), m.group(2)
    if marker_re.search(body):
      matched.add(node_id)
    body_no_strs = _IR_STR_OR_COMMENT_RE.sub(
        lambda sm: '""' if sm.group(0).startswith('"') else "", body
    )
    for ref in _IR_MD_REF_RE.findall(body_no_strs):
      if ref != node_id:
        parents[ref].add(node_id)
  if not matched:
    return set()
  closure = set(matched)
  stack = list(matched)
  while stack:
    cur = stack.pop()
    for par in parents.get(cur, ()):
      if par not in closure:
        closure.add(par)
        stack.append(par)
  return closure


def _detect_l25_ir_markers(post_ir: str) -> dict[str, Any]:
  """Inspect post-opt LLVM IR for L25 auto AMAC / Micro-Buffer markers.

  Distinguishes hand-written `mbuf` metadata + `@llvm.prefetch` (already
  present in `jit_probe.cpp`) from LambSSA auto-pass markers:
    - `.mbuf_v` / `.mbuf_t` basic-block labels (`RunMicroBufferPass`), allowing
      LLVM deduplication suffixes with or without a dot (`.1` or `12`)
    - `.am.*` basic-block labels (`kLoopStateMachine` / `LowerWhileChainToAmacRing`),
      including post-`simplifycfg` layouts where `.am.go` or `.am.x` is folded
    - Durable loop metadata `!"tinylamb.l25.amac"` / `!"tinylamb.l25.mbuf"`
      referenced via `!llvm.loop !<id>`
  """
  prefetch_calls = 0
  for raw in post_ir.splitlines():
    code = raw.split(";", 1)[0]
    if _PREFETCH_CALL_RE.search(code):
      prefetch_calls += 1
  has_mbuf_meta = bool(_L25_MBUF_META_RE.search(post_ir))
  amac_md_ids = _collect_loop_md_ids(post_ir, _L25_AMAC_LOOP_META_RE)
  mbuf_md_ids = _collect_loop_md_ids(post_ir, _L25_MBUF_LOOP_META_RE)
  mbuf_label_fns: list[str] = []
  amac_sm_fns: list[str] = []
  for fn_name, body in _iter_ir_functions(post_ir):
    code = _strip_ir_comments_and_strings(body)
    loop_ids = (
        set(_IR_LOOP_MD_ATTACH_RE.findall(code))
        if (amac_md_ids or mbuf_md_ids)
        else set()
    )
    if _L25_MBUF_LABEL_RE.search(code) or (loop_ids & mbuf_md_ids):
      mbuf_label_fns.append(fn_name)
    if _L25_AMAC_LABEL_RE.search(code) or (loop_ids & amac_md_ids):
      amac_sm_fns.append(fn_name)
  has_auto_marker = bool(mbuf_label_fns or amac_sm_fns)
  return {
      "prefetch_calls": prefetch_calls,
      "has_mbuf_metadata": has_mbuf_meta,
      "mbuf_label_fns": mbuf_label_fns,
      "amac_state_machine_fns": amac_sm_fns,
      "has_l25_ir_marker": bool(prefetch_calls > 0 and has_auto_marker),
  }


def _detect_l29_gp_markers(post_ir: str) -> dict[str, Any]:
  """Inspect post-opt LLVM IR for L29 2-stage AoS Group-Prefetch markers."""
  prefetch_calls = 0
  for raw in post_ir.splitlines():
    code = raw.split(";", 1)[0]
    if _PREFETCH_CALL_RE.search(code):
      prefetch_calls += 1
  gp_md_ids = _collect_loop_md_ids(post_ir, _L29_GP_LOOP_META_RE)
  gp_fns: list[str] = []
  for fn_name, body in _iter_ir_functions(post_ir):
    code = _strip_ir_comments_and_strings(body)
    loop_ids = (
        set(_IR_LOOP_MD_ATTACH_RE.findall(code)) if gp_md_ids else set()
    )
    if _L29_GP_LABEL_RE.search(code) or (loop_ids & gp_md_ids):
      gp_fns.append(fn_name)
  return {
      "prefetch_calls": prefetch_calls,
      "gp_fns": gp_fns,
      "has_l29_gp_marker": bool(prefetch_calls > 0 and gp_fns),
  }


def _parse_scale_up_int(val: Any, key: str, source_tag: str) -> int:
  """Validate and coerce a tracked Scale-Up JSON counter value to int."""
  if isinstance(val, bool):
    raise ValueError(
        f"invalid boolean counter value for {key!r} in {source_tag}: {val!r}"
    )
  if isinstance(val, int):
    return val
  if isinstance(val, float):
    if not math.isfinite(val):
      raise ValueError(
          f"non-finite counter value for {key!r} in {source_tag}: {val!r}"
      )
    if not val.is_integer():
      raise ValueError(
          f"non-integer float counter value for {key!r} in {source_tag}: {val!r}"
      )
    return int(val)
  raise ValueError(
      f"invalid counter value for {key!r} in {source_tag}: expected integer, "
      f"got {type(val).__name__} ({val!r})"
  )


def _merge_scale_up_rule_counts(
    obj: dict[str, Any],
    source_tag: str,
    counts: dict[str, int],
    sources: dict[str, list[str]],
    l25_stats: dict[str, int],
) -> None:
  """Extract tracked Scale-Up rule counts from a single JSON object.

  If an object provides an explicit `L25` / `l25_auto_amac_mbuf` count alongside
  `amac_loops_lowered` / `micro_buffers_inserted`, keep the sub-counters in
  `l25_stats` without double-counting them into `L25`. Likewise, do not
  double-count `partition_chains_wired` when explicit `L12` is present.
  """
  for container_key in ("scale_up", "passes", "rule_counts", "lamb_ssa"):
    if container_key in obj and not isinstance(obj[container_key], dict):
      raise ValueError(
          f"invalid {container_key!r} container in {source_tag}: "
          f"expected dict, got {type(obj[container_key]).__name__}"
      )

  obj_explicit_l25 = False
  obj_l25_sub = 0
  obj_l25_sub_tags: list[str] = []
  obj_explicit_l12 = False
  obj_l12_sub = 0
  obj_l12_sub_tags: list[str] = []

  def _record(rule: str, val: int, sub_tag: str) -> None:
    counts[rule] = counts.get(rule, 0) + val
    tag = f"{source_tag}:{sub_tag}"
    if tag not in sources[rule]:
      sources[rule].append(tag)

  def _handle_kv(k: str, v: Any, sub_tag: str) -> None:
    nonlocal obj_explicit_l25, obj_l25_sub, obj_explicit_l12, obj_l12_sub
    kl = str(k).strip().lower()
    rule = _SCALE_UP_KEY_TO_RULE.get(kl)
    if rule is None:
      return
    ival = _parse_scale_up_int(v, str(k), source_tag)
    if kl in ("amac_loops_lowered", "micro_buffers_inserted"):
      l25_stats[kl] = l25_stats.get(kl, 0) + ival
      obj_l25_sub += ival
      obj_l25_sub_tags.append(f"{source_tag}:{sub_tag}")
      return
    if kl == "partition_chains_wired":
      obj_l12_sub += ival
      obj_l12_sub_tags.append(f"{source_tag}:{sub_tag}")
      return
    if kl in ("l25", "l25_auto_amac_mbuf"):
      obj_explicit_l25 = True
    elif kl == "l12":
      obj_explicit_l12 = True
    _record(rule, ival, sub_tag)

  for container_key in ("scale_up", "passes", "rule_counts", "lamb_ssa"):
    sub = obj.get(container_key)
    if sub is None:
      continue
    for k, v in sub.items():
      _handle_kv(k, v, f"{container_key}.{k}")

  for k, v in obj.items():
    kl = str(k).strip().lower()
    if kl in ("scale_up", "passes", "rule_counts", "lamb_ssa", "kernels"):
      continue
    _handle_kv(k, v, str(k))

  if obj_l25_sub_tags and not obj_explicit_l25:
    counts["L25"] = counts.get("L25", 0) + obj_l25_sub
    for tag in obj_l25_sub_tags:
      if tag not in sources["L25"]:
        sources["L25"].append(tag)
  if obj_l12_sub_tags and not obj_explicit_l12:
    counts["L12"] = counts.get("L12", 0) + obj_l12_sub
    for tag in obj_l12_sub_tags:
      if tag not in sources["L12"]:
        sources["L12"].append(tag)


def _merge_scale_up_json_object(
    obj: Any,
    source_tag: str,
    counts: dict[str, int],
    sources: dict[str, list[str]],
    l25_stats: dict[str, int],
) -> None:
  """Merge Scale-Up counters from a root JSON/JSONL object and its kernels[].

  Diagnostic `tier == "D"` kernel records are excluded from merged counts (while
  still validated fail-closed) so Tier-D compiles cannot mask dead passes in
  Tier A/B or leak through top-level rollups. When both top-level and
  non-Tier-D `kernels[]` report the same rule, prefer `kernels[]` (including
  `l25_stats` as a whole for `L25`) to avoid double-counting or leaking
  stale top-level sub-counters.
  """
  if not isinstance(obj, dict):
    raise ValueError(
        f"invalid JSON object in {source_tag}: expected dict, "
        f"got {type(obj).__name__}"
    )
  top_counts: dict[str, int] = {}
  top_sources: dict[str, list[str]] = defaultdict(list)
  top_l25_stats: dict[str, int] = {}
  _merge_scale_up_rule_counts(
      obj, source_tag, top_counts, top_sources, top_l25_stats
  )

  kern_counts: dict[str, int] = {}
  kern_sources: dict[str, list[str]] = defaultdict(list)
  kern_l25_stats: dict[str, int] = {}
  tier_d_rules: set[str] = set()
  if "kernels" in obj:
    kernels = obj["kernels"]
    if not isinstance(kernels, list):
      raise ValueError(
          f"invalid 'kernels' container in {source_tag}: "
          f"expected list, got {type(kernels).__name__}"
      )
    for idx, krec in enumerate(kernels):
      if not isinstance(krec, dict):
        raise ValueError(
            f"invalid kernel entry kernels[{idx}] in {source_tag}: "
            f"expected dict, got {type(krec).__name__}"
        )
      if str(krec.get("tier") or "").strip().upper() == "D":
        td_counts: dict[str, int] = {}
        td_sources: dict[str, list[str]] = defaultdict(list)
        td_l25_stats: dict[str, int] = {}
        _merge_scale_up_rule_counts(
            krec,
            f"{source_tag}:kernels[{idx}]",
            td_counts,
            td_sources,
            td_l25_stats,
        )
        tier_d_rules.update(td_counts)
        continue
      _merge_scale_up_rule_counts(
          krec,
          f"{source_tag}:kernels[{idx}]",
          kern_counts,
          kern_sources,
          kern_l25_stats,
      )

  for rule in set(top_counts) | set(kern_counts):
    if rule in kern_counts:
      counts[rule] = counts.get(rule, 0) + kern_counts[rule]
      for tag in kern_sources[rule]:
        if tag not in sources[rule]:
          sources[rule].append(tag)
    elif rule not in tier_d_rules:
      counts[rule] = counts.get(rule, 0) + top_counts[rule]
      for tag in top_sources[rule]:
        if tag not in sources[rule]:
          sources[rule].append(tag)

  if "L25" in kern_counts:
    for sk, sv in kern_l25_stats.items():
      l25_stats[sk] = l25_stats.get(sk, 0) + sv
  elif "L25" not in tier_d_rules:
    for sk, sv in top_l25_stats.items():
      l25_stats[sk] = l25_stats.get(sk, 0) + sv


def _parse_scale_up_stats_and_logs(
    stats_paths: Iterable[Path],
    log_paths: Iterable[Path],
) -> dict[str, Any]:
  """Collect Scale-Up rule counters and L25 stats from JSON/JSONL and logs."""
  counts: dict[str, int] = {}
  sources: dict[str, list[str]] = defaultdict(list)
  l25_stats: dict[str, int] = {}
  negative_source_rules: list[str] = []
  stats_files_read = 0
  log_files_read = 0

  def _record_negatives(local_counts: dict[str, int]) -> None:
    for r, v in local_counts.items():
      if v < 0 and r in TRACKED_SCALE_UP_RULES and r not in negative_source_rules:
        negative_source_rules.append(r)

  for p in sorted(set(stats_paths)):
    if not p.is_file():
      continue
    text = p.read_text(encoding="utf-8", errors="replace").strip()
    if not text:
      continue
    stats_files_read += 1
    if p.suffix == ".jsonl":
      for line in text.splitlines():
        line = line.strip()
        if not line:
          continue
        obj = json.loads(line)
        local_counts: dict[str, int] = {}
        _merge_scale_up_json_object(obj, p.name, local_counts, sources, l25_stats)
        _record_negatives(local_counts)
        for r, v in local_counts.items():
          counts[r] = counts.get(r, 0) + v
    else:
      obj = json.loads(text)
      local_counts = {}
      _merge_scale_up_json_object(obj, p.name, local_counts, sources, l25_stats)
      _record_negatives(local_counts)
      for r, v in local_counts.items():
        counts[r] = counts.get(r, 0) + v

  for p in sorted(set(log_paths)):
    if not p.is_file():
      continue
    text = p.read_text(encoding="utf-8", errors="replace")
    log_files_read += 1
    local_counts = {}
    file_explicit_l25 = False
    file_l25_sub = 0
    file_l25_sub_tags: list[str] = []
    file_explicit_l12 = False
    file_l12_sub = 0
    file_l12_sub_tags: list[str] = []
    for m in _SCALE_UP_LOG_RULE_RE.finditer(text):
      rule = m.group(1).upper()
      local_counts[rule] = local_counts.get(rule, 0) + int(m.group(2))
      if rule == "L25":
        file_explicit_l25 = True
      elif rule == "L12":
        file_explicit_l12 = True
      tag = f"{p.name}:{rule}"
      if tag not in sources[rule]:
        sources[rule].append(tag)
    for m in _SCALE_UP_LOG_KEY_RE.finditer(text):
      kl = m.group(1).lower()
      val = int(m.group(2))
      rule = _SCALE_UP_KEY_TO_RULE[kl]
      tag = f"{p.name}:{kl}"
      if kl in ("amac_loops_lowered", "micro_buffers_inserted"):
        l25_stats[kl] = l25_stats.get(kl, 0) + val
        file_l25_sub += val
        file_l25_sub_tags.append(tag)
        continue
      if kl == "partition_chains_wired":
        file_l12_sub += val
        file_l12_sub_tags.append(tag)
        continue
      if kl == "l25_auto_amac_mbuf":
        file_explicit_l25 = True
      local_counts[rule] = local_counts.get(rule, 0) + val
      if tag not in sources[rule]:
        sources[rule].append(tag)
    for pm in _SCALE_UP_LOG_PARTITION_CHAINS_RE.finditer(text):
      file_l12_sub += int(pm.group(1))
      file_l12_sub_tags.append(f"{p.name}:partition_chains")
    if file_l25_sub_tags and not file_explicit_l25:
      local_counts["L25"] = local_counts.get("L25", 0) + file_l25_sub
      for tag in file_l25_sub_tags:
        if tag not in sources["L25"]:
          sources["L25"].append(tag)
    if file_l12_sub_tags and not file_explicit_l12:
      local_counts["L12"] = local_counts.get("L12", 0) + file_l12_sub
      for tag in file_l12_sub_tags:
        if tag not in sources["L12"]:
          sources["L12"].append(tag)
    _record_negatives(local_counts)
    for r, v in local_counts.items():
      counts[r] = counts.get(r, 0) + v

  counters_out: dict[str, int | None] = {
      r: counts.get(r) for r in TRACKED_SCALE_UP_RULES
  }
  dead_passes = [
      r
      for r in TRACKED_SCALE_UP_RULES
      if counters_out[r] is not None and counters_out[r] <= 0
  ]
  unavailable_rules = [
      r for r in TRACKED_SCALE_UP_RULES if counters_out[r] is None
  ]
  return {
      "stats_files_read": stats_files_read,
      "log_files_read": log_files_read,
      "counters": counters_out,
      "sources": {r: sources.get(r, []) for r in TRACKED_SCALE_UP_RULES},
      "dead_passes": dead_passes,
      "unavailable_rules": unavailable_rules,
      "negative_source_rules": negative_source_rules,
      "l25_stats": l25_stats,
  }


def _parse_nonneg_report_int(val: Any, field: str, source_tag: str) -> int:
  """Validate a non-negative integer field inside a saved scale-up report."""
  ival = _parse_scale_up_int(val, field, source_tag)
  if ival < 0:
    raise ValueError(
        f"negative counter value for {field!r} in {source_tag}: {ival}"
    )
  return ival


def _load_scale_up_report_file(path: Path) -> dict[str, dict[str, Any]]:
  """Load and validate per-corpus entries from a saved report JSON file.

  Accepts either a full `check_jit_ir_gate.py --json` report (with
  `"scale_up_report": {"corpora": {...}}`) or a standalone scale-up report dict
  (with `"corpora": {...}`).
  """
  source_tag = str(path)
  data = json.loads(path.read_text(encoding="utf-8"))
  if not isinstance(data, dict):
    raise ValueError(
        f"invalid scale-up report {source_tag}: expected JSON object"
    )
  su_obj = data["scale_up_report"] if "scale_up_report" in data else data
  if not isinstance(su_obj, dict):
    raise ValueError(
        f"invalid 'scale_up_report' in {source_tag}: expected dict"
    )
  corpora = su_obj.get("corpora")
  if not isinstance(corpora, dict) or not corpora:
    raise ValueError(
        f"invalid or empty 'corpora' in {source_tag}: expected non-empty dict"
    )
  out: dict[str, dict[str, Any]] = {}
  for label, entry in corpora.items():
    if not isinstance(entry, dict):
      raise ValueError(
          f"invalid corpus entry {label!r} in {source_tag}: expected dict"
      )
    vl = entry.get("hot_loop_load_volatile")
    ud = entry.get("unhoisted_descriptor_loads")
    l25 = entry.get("l25_auto_amac_mbuf")
    dp = entry.get("dead_pass_counters")
    for key, sub in (
        ("hot_loop_load_volatile", vl),
        ("unhoisted_descriptor_loads", ud),
        ("l25_auto_amac_mbuf", l25),
        ("dead_pass_counters", dp),
    ):
      if not isinstance(sub, dict):
        raise ValueError(
            f"invalid {key!r} for corpus {label!r} in {source_tag}: "
            "expected dict"
        )
    vl_norm = dict(vl)
    for fk in ("total", "in_loops", "in_loops_non_tier_d"):
      vl_norm[fk] = _parse_nonneg_report_int(
          vl.get(fk), f"hot_loop_load_volatile.{fk}", f"{source_tag}:{label}"
      )
    ud_norm = dict(ud)
    for fk in (
        "total",
        "non_tier_d_total",
        "dominates_latch",
        "conditional_in_loop",
        "in_cold_bb",
    ):
      ud_norm[fk] = _parse_nonneg_report_int(
          ud.get(fk),
          f"unhoisted_descriptor_loads.{fk}",
          f"{source_tag}:{label}",
      )
    for opt_fk in (
        "non_tier_d_dominates_latch",
        "non_tier_d_conditional_in_loop",
        "non_tier_d_in_cold_bb",
        "clobbered_or_aliased",
        "clobbered_by_call",
        "aliased_by_store",
        "non_tier_d_clobbered_or_aliased",
        "non_tier_d_clobbered_by_call",
        "non_tier_d_aliased_by_store",
    ):
      if opt_fk in ud and ud[opt_fk] is not None:
        ud_norm[opt_fk] = _parse_nonneg_report_int(
            ud[opt_fk],
            f"unhoisted_descriptor_loads.{opt_fk}",
            f"{source_tag}:{label}",
        )
      else:
        ud_norm[opt_fk] = 0
    markers = l25.get("ir_l25_marker_modules")
    if not isinstance(markers, list) or not all(
        isinstance(m, str) and m.strip() for m in markers
    ):
      raise ValueError(
          f"invalid 'ir_l25_marker_modules' for corpus {label!r} in "
          f"{source_tag}: expected list of non-empty strings"
      )
    raw_counters = dp.get("counters")
    if not isinstance(raw_counters, dict):
      raise ValueError(
          f"invalid 'dead_pass_counters.counters' for corpus {label!r} in "
          f"{source_tag}: expected dict"
      )
    norm_counters: dict[str, int | None] = {}
    for r in TRACKED_SCALE_UP_RULES:
      rv = raw_counters.get(r)
      if rv is None:
        norm_counters[r] = None
      else:
        norm_counters[r] = _parse_scale_up_int(
            rv, f"counters.{r}", f"{source_tag}:{label}"
        )
    raw_sources = dp.get("sources")
    if raw_sources is None:
      norm_sources: dict[str, list[str]] = {r: [] for r in TRACKED_SCALE_UP_RULES}
    elif isinstance(raw_sources, dict):
      norm_sources = {}
      for r in TRACKED_SCALE_UP_RULES:
        sv = raw_sources.get(r, [])
        if not isinstance(sv, list) or not all(isinstance(x, str) for x in sv):
          raise ValueError(
              f"invalid 'dead_pass_counters.sources.{r}' for corpus {label!r} "
              f"in {source_tag}: expected list of strings"
          )
        norm_sources[r] = list(sv)
    else:
      raise ValueError(
          f"invalid 'dead_pass_counters.sources' for corpus {label!r} in "
          f"{source_tag}: expected dict"
      )
    raw_negs = dp.get("negative_source_rules")
    if raw_negs is None:
      norm_negs: list[str] = []
    elif isinstance(raw_negs, list) and all(
        isinstance(x, str) for x in raw_negs
    ):
      norm_negs = list(raw_negs)
    else:
      raise ValueError(
          f"invalid 'dead_pass_counters.negative_source_rules' for corpus "
          f"{label!r} in {source_tag}: expected list of strings"
      )
    dp_norm = dict(dp)
    dp_norm["tracked_rules"] = list(TRACKED_SCALE_UP_RULES)
    dp_norm["counters"] = norm_counters
    dp_norm["sources"] = norm_sources
    dp_norm["negative_source_rules"] = norm_negs
    dp_norm["dead_passes"] = [
        r
        for r in TRACKED_SCALE_UP_RULES
        if norm_counters[r] is not None and norm_counters[r] <= 0
    ]
    dp_norm["unavailable_rules"] = [
        r for r in TRACKED_SCALE_UP_RULES if norm_counters[r] is None
    ]
    l25_norm = dict(l25)
    l25_norm["ir_l25_marker_modules"] = list(markers)
    loaded_entry: dict[str, Any] = {
        **entry,
        "hot_loop_load_volatile": vl_norm,
        "unhoisted_descriptor_loads": ud_norm,
        "l25_auto_amac_mbuf": l25_norm,
        "dead_pass_counters": dp_norm,
    }
    raw_simd = entry.get("simd_rows_pct")
    if raw_simd is not None:
      if not isinstance(raw_simd, dict):
        raise ValueError(
            f"invalid 'simd_rows_pct' for corpus {label!r} in {source_tag}: "
            "expected dict"
        )
      s_rows = _parse_nonneg_report_int(
          raw_simd.get("simd_rows", 0),
          "simd_rows_pct.simd_rows",
          f"{source_tag}:{label}",
      )
      t_rows = _parse_nonneg_report_int(
          raw_simd.get("total_rows", 0),
          "simd_rows_pct.total_rows",
          f"{source_tag}:{label}",
      )
      loaded_entry["simd_rows_pct"] = {
          "simd_rows": s_rows,
          "total_rows": t_rows,
          "pct": round(100.0 * s_rows / t_rows, 2) if t_rows > 0 else None,
      }
    raw_avg = entry.get("avg_rows_per_jit_call")
    if raw_avg is not None:
      if not isinstance(raw_avg, dict):
        raise ValueError(
            f"invalid 'avg_rows_per_jit_call' for corpus {label!r} in "
            f"{source_tag}: expected dict"
        )
      norm_avg: dict[str, dict[str, Any]] = {}
      for bk in ("overall", "group_agg", "ht_probe"):
        bv = raw_avg.get(bk)
        if bv is None:
          norm_avg[bk] = {"rows": 0, "calls": 0, "avg": None}
          continue
        if not isinstance(bv, dict):
          raise ValueError(
              f"invalid 'avg_rows_per_jit_call.{bk}' for corpus {label!r} in "
              f"{source_tag}: expected dict"
          )
        br = _parse_nonneg_report_int(
            bv.get("rows", 0),
            f"avg_rows_per_jit_call.{bk}.rows",
            f"{source_tag}:{label}",
        )
        bc = _parse_nonneg_report_int(
            bv.get("calls", 0),
            f"avg_rows_per_jit_call.{bk}.calls",
            f"{source_tag}:{label}",
        )
        bavg_raw = bv.get("avg")
        if bavg_raw is not None and (
            isinstance(bavg_raw, bool)
            or not isinstance(bavg_raw, (int, float))
            or not math.isfinite(bavg_raw)
            or bavg_raw < 0
        ):
          raise ValueError(
              f"invalid 'avg_rows_per_jit_call.{bk}.avg' for corpus "
              f"{label!r} in {source_tag}: {bavg_raw!r}"
          )
        norm_avg[bk] = {
            "rows": br,
            "calls": bc,
            "avg": (
                round(br / bc, 2)
                if (bc > 0 and bavg_raw is not None)
                else None
            ),
        }
      loaded_entry["avg_rows_per_jit_call"] = norm_avg
    raw_gp = entry.get("gp_active_modules")
    if raw_gp is not None:
      if not isinstance(raw_gp, dict):
        raise ValueError(
            f"invalid 'gp_active_modules' for corpus {label!r} in "
            f"{source_tag}: expected dict"
        )
      act = raw_gp.get("active_modules", [])
      htk = raw_gp.get("ht_kernel_modules", [])
      gp_fns = raw_gp.get("ir_gp_fns", [])
      for fk, fv in (
          ("active_modules", act),
          ("ht_kernel_modules", htk),
          ("ir_gp_fns", gp_fns),
      ):
        if not isinstance(fv, list) or not all(
            isinstance(x, str) and x.strip() for x in fv
        ):
          raise ValueError(
              f"invalid 'gp_active_modules.{fk}' for corpus {label!r} in "
              f"{source_tag}: expected list of non-empty strings"
          )
      act_ht = sum(1 for m in act if m in set(htk))
      loaded_entry["gp_active_modules"] = {
          "active_modules": list(act),
          "active_count": len(act),
          "active_ht_count": act_ht,
          "ht_kernel_modules": list(htk),
          "ht_kernel_count": len(htk),
          "pct_of_ht_kernels": (
              round(100.0 * act_ht / len(htk), 2) if htk else None
          ),
          "ir_gp_fns": list(gp_fns),
      }
    raw_hs = entry.get("interpreted_heavy_stages")
    if raw_hs is not None:
      if not isinstance(raw_hs, dict):
        raise ValueError(
            f"invalid 'interpreted_heavy_stages' for corpus {label!r} in "
            f"{source_tag}: expected dict"
        )
      hs_status = str(raw_hs.get("status", "unavailable"))
      if hs_status not in ("available", "unavailable"):
        raise ValueError(
            f"invalid 'interpreted_heavy_stages.status' for corpus {label!r} "
            f"in {source_tag}: {hs_status!r}"
        )
      hs_cnt_raw = raw_hs.get("count")
      hs_cnt = (
          None
          if hs_cnt_raw is None
          else _parse_nonneg_report_int(
              hs_cnt_raw,
              "interpreted_heavy_stages.count",
              f"{source_tag}:{label}",
          )
      )
      loaded_entry["interpreted_heavy_stages"] = {
          "status": hs_status,
          "count": hs_cnt,
          "min_rows": _parse_nonneg_report_int(
              raw_hs.get("min_rows", INTERPRETED_HEAVY_STAGE_MIN_ROWS),
              "interpreted_heavy_stages.min_rows",
              f"{source_tag}:{label}",
          ),
          "heavy_pipelines": _parse_nonneg_report_int(
              raw_hs.get("heavy_pipelines", 0),
              "interpreted_heavy_stages.heavy_pipelines",
              f"{source_tag}:{label}",
          ),
          "ambiguous_pipelines": _parse_nonneg_report_int(
              raw_hs.get("ambiguous_pipelines", 0),
              "interpreted_heavy_stages.ambiguous_pipelines",
              f"{source_tag}:{label}",
          ),
          "pipelines_without_rows": _parse_nonneg_report_int(
              raw_hs.get("pipelines_without_rows", 0),
              "interpreted_heavy_stages.pipelines_without_rows",
              f"{source_tag}:{label}",
          ),
          "log_files_read": _parse_nonneg_report_int(
              raw_hs.get("log_files_read", 0),
              "interpreted_heavy_stages.log_files_read",
              f"{source_tag}:{label}",
          ),
      }
    out[str(label)] = loaded_entry
  return out


def _aggregate_scale_up_corpora(
    by_corpus: dict[str, dict[str, Any]],
    *,
    extra_dead_pass_info: dict[str, Any] | None = None,
) -> dict[str, Any]:
  """Aggregate tracked Scale-Up counters, L25 IR markers, and IR breakdowns."""
  agg_counts: dict[str, int | None] = {r: None for r in TRACKED_SCALE_UP_RULES}
  agg_sources: dict[str, list[str]] = {r: [] for r in TRACKED_SCALE_UP_RULES}
  negative_source_rules: list[str] = []

  def _fold_counters(
      src_label: str,
      counters: dict[str, int | None],
      sources: dict[str, list[str]],
      neg_rules: Iterable[str] = (),
  ) -> None:
    for nr in neg_rules:
      if nr in TRACKED_SCALE_UP_RULES and nr not in negative_source_rules:
        negative_source_rules.append(nr)
    for r in TRACKED_SCALE_UP_RULES:
      val = counters.get(r)
      if val is None:
        continue
      agg_counts[r] = val if agg_counts[r] is None else agg_counts[r] + val
      if val < 0 and r not in negative_source_rules:
        negative_source_rules.append(r)
      for st in sources.get(r, ()):
        tagged = f"[{src_label}]{st}"
        if tagged not in agg_sources[r]:
          agg_sources[r].append(tagged)

  vol_total = 0
  vol_in_loops = 0
  vol_in_loops_non_tier_d = 0
  desc_total = 0
  desc_non_tier_d = 0
  desc_dom = 0
  desc_cond = 0
  desc_cold = 0
  desc_dom_ntd = 0
  desc_cond_ntd = 0
  desc_cold_ntd = 0
  desc_clob = 0
  desc_clob_call = 0
  desc_clob_store = 0
  desc_clob_ntd = 0
  desc_clob_call_ntd = 0
  desc_clob_store_ntd = 0
  marker_mods: list[str] = []
  simd_rows_sum = 0
  total_rows_sum = 0
  avg_buckets: dict[str, dict[str, Any]] = {
      bk: {"rows": 0, "calls": 0, "has_rows": False}
      for bk in ("overall", "group_agg", "ht_probe")
  }
  gp_active_mods: list[str] = []
  gp_ht_mods: list[str] = []
  gp_active_ht_count = 0
  heavy_stages_avail = False
  heavy_stages_sum = 0
  heavy_stages_pipelines = 0
  heavy_stages_ambig = 0
  heavy_stages_no_rows = 0
  heavy_stages_files = 0

  for label, su in sorted(by_corpus.items()):
    vl = su["hot_loop_load_volatile"]
    vol_total += vl["total"]
    vol_in_loops += vl["in_loops"]
    vol_in_loops_non_tier_d += vl["in_loops_non_tier_d"]

    ud = su["unhoisted_descriptor_loads"]
    desc_total += ud["total"]
    desc_non_tier_d += ud["non_tier_d_total"]
    desc_dom += ud["dominates_latch"]
    desc_cond += ud["conditional_in_loop"]
    desc_cold += ud["in_cold_bb"]
    desc_dom_ntd += ud.get("non_tier_d_dominates_latch", 0)
    desc_cond_ntd += ud.get("non_tier_d_conditional_in_loop", 0)
    desc_cold_ntd += ud.get("non_tier_d_in_cold_bb", 0)
    desc_clob += ud.get("clobbered_or_aliased", 0)
    desc_clob_call += ud.get("clobbered_by_call", 0)
    desc_clob_store += ud.get("aliased_by_store", 0)
    desc_clob_ntd += ud.get("non_tier_d_clobbered_or_aliased", 0)
    desc_clob_call_ntd += ud.get("non_tier_d_clobbered_by_call", 0)
    desc_clob_store_ntd += ud.get("non_tier_d_aliased_by_store", 0)

    for mod in su["l25_auto_amac_mbuf"]["ir_l25_marker_modules"]:
      tagged_mod = f"{label}:{mod}"
      if tagged_mod not in marker_mods:
        marker_mods.append(tagged_mod)

    sr = su.get("simd_rows_pct")
    if isinstance(sr, dict):
      simd_rows_sum += int(sr.get("simd_rows", 0))
      total_rows_sum += int(sr.get("total_rows", 0))

    ar = su.get("avg_rows_per_jit_call")
    if isinstance(ar, dict):
      for bk in ("overall", "group_agg", "ht_probe"):
        bv = ar.get(bk)
        if isinstance(bv, dict):
          avg_buckets[bk]["rows"] += int(bv.get("rows", 0))
          avg_buckets[bk]["calls"] += int(bv.get("calls", 0))
          if bv.get("avg") is not None:
            avg_buckets[bk]["has_rows"] = True

    gp = su.get("gp_active_modules")
    if isinstance(gp, dict):
      ht_set = set(gp.get("ht_kernel_modules", ()))
      for mod in gp.get("active_modules", ()):
        tagged_mod = f"{label}:{mod}"
        if tagged_mod not in gp_active_mods:
          gp_active_mods.append(tagged_mod)
          if mod in ht_set:
            gp_active_ht_count += 1
      for mod in gp.get("ht_kernel_modules", ()):
        tagged_mod = f"{label}:{mod}"
        if tagged_mod not in gp_ht_mods:
          gp_ht_mods.append(tagged_mod)

    hs = su.get("interpreted_heavy_stages")
    if isinstance(hs, dict):
      heavy_stages_files += int(hs.get("log_files_read", 0))
      heavy_stages_pipelines += int(hs.get("heavy_pipelines", 0))
      heavy_stages_ambig += int(hs.get("ambiguous_pipelines", 0))
      heavy_stages_no_rows += int(hs.get("pipelines_without_rows", 0))
      if hs.get("status") == "available" and hs.get("count") is not None:
        heavy_stages_avail = True
        heavy_stages_sum += int(hs["count"])

    dp = su["dead_pass_counters"]
    _fold_counters(
        label,
        dp["counters"],
        dp["sources"],
        dp.get("negative_source_rules", ()),
    )

  if extra_dead_pass_info is not None:
    _fold_counters(
        "aggregate",
        extra_dead_pass_info["counters"],
        extra_dead_pass_info["sources"],
        extra_dead_pass_info.get("negative_source_rules", ()),
    )

  dead_passes = [
      r
      for r in TRACKED_SCALE_UP_RULES
      if agg_counts[r] is not None and agg_counts[r] <= 0
  ]
  unavailable_rules = [
      r for r in TRACKED_SCALE_UP_RULES if agg_counts[r] is None
  ]
  return {
      "tracked_rules": list(TRACKED_SCALE_UP_RULES),
      "counters": agg_counts,
      "sources": agg_sources,
      "dead_passes": dead_passes,
      "unavailable_rules": unavailable_rules,
      "negative_source_rules": negative_source_rules,
      "ir_l25_marker_modules": marker_mods,
      "hot_loop_load_volatile": {
          "total": vol_total,
          "in_loops": vol_in_loops,
          "in_loops_non_tier_d": vol_in_loops_non_tier_d,
      },
      "unhoisted_descriptor_loads": {
          "total": desc_total,
          "non_tier_d_total": desc_non_tier_d,
          "dominates_latch": desc_dom,
          "conditional_in_loop": desc_cond,
          "in_cold_bb": desc_cold,
          "non_tier_d_dominates_latch": desc_dom_ntd,
          "non_tier_d_conditional_in_loop": desc_cond_ntd,
          "non_tier_d_in_cold_bb": desc_cold_ntd,
          "clobbered_or_aliased": desc_clob,
          "clobbered_by_call": desc_clob_call,
          "aliased_by_store": desc_clob_store,
          "non_tier_d_clobbered_or_aliased": desc_clob_ntd,
          "non_tier_d_clobbered_by_call": desc_clob_call_ntd,
          "non_tier_d_aliased_by_store": desc_clob_store_ntd,
      },
      "simd_rows_pct": {
          "simd_rows": simd_rows_sum,
          "total_rows": total_rows_sum,
          "pct": (
              round(100.0 * simd_rows_sum / total_rows_sum, 2)
              if total_rows_sum > 0
              else None
          ),
      },
      "avg_rows_per_jit_call": {
          bk: {
              "rows": b["rows"],
              "calls": b["calls"],
              "avg": (
                  round(b["rows"] / b["calls"], 2)
                  if (b["calls"] > 0 and b["has_rows"])
                  else None
              ),
          }
          for bk, b in avg_buckets.items()
      },
      "gp_active_modules": {
          "active_modules": gp_active_mods,
          "active_count": len(gp_active_mods),
          "active_ht_count": gp_active_ht_count,
          "ht_kernel_modules": gp_ht_mods,
          "ht_kernel_count": len(gp_ht_mods),
          "pct_of_ht_kernels": (
              round(100.0 * gp_active_ht_count / len(gp_ht_mods), 2)
              if gp_ht_mods
              else None
          ),
      },
      "interpreted_heavy_stages": {
          "status": "available" if heavy_stages_avail else "unavailable",
          "count": heavy_stages_sum if heavy_stages_avail else None,
          "min_rows": INTERPRETED_HEAVY_STAGE_MIN_ROWS,
          "heavy_pipelines": heavy_stages_pipelines,
          "ambiguous_pipelines": heavy_stages_ambig,
          "pipelines_without_rows": heavy_stages_no_rows,
          "log_files_read": heavy_stages_files,
      },
  }


def _evaluate_scale_up_strict(
    by_corpus: dict[str, dict[str, Any]],
    aggregate: dict[str, Any],
) -> list[str]:
  """Evaluate fail-closed `--strict-scale-up` assertions."""
  strict_failures: list[str] = []
  for label, su in sorted(by_corpus.items()):
    vl = su["hot_loop_load_volatile"]
    ud = su["unhoisted_descriptor_loads"]
    if vl["in_loops_non_tier_d"] > 0:
      strict_failures.append(
          f"[{label}] scale-up hot_loop_load_volatile="
          f"{vl['in_loops_non_tier_d']} (must be 0 with --strict-scale-up)"
      )
    if ud["non_tier_d_total"] > 0:
      strict_failures.append(
          f"[{label}] scale-up unhoisted_descriptor_loads="
          f"{ud['non_tier_d_total']} "
          f"(dom_latch={ud.get('non_tier_d_dominates_latch', 0)}, "
          f"cond={ud.get('non_tier_d_conditional_in_loop', 0)}, "
          f"cold_bb={ud.get('non_tier_d_in_cold_bb', 0)}, "
          f"clobbered_or_aliased={ud.get('non_tier_d_clobbered_or_aliased', ud.get('clobbered_or_aliased', 0))}; "
          "must be 0 with --strict-scale-up)"
      )

  scope_label = next(iter(by_corpus)) if len(by_corpus) == 1 else "aggregate"
  if aggregate["dead_passes"]:
    strict_failures.append(
        f"[{scope_label}] scale-up dead_passes="
        f"{aggregate['dead_passes']} "
        "(all tracked rules must be > 0 with --strict-scale-up)"
    )
  if aggregate["negative_source_rules"]:
    strict_failures.append(
        f"[{scope_label}] scale-up negative_source_rules="
        f"{aggregate['negative_source_rules']} "
        "(negative rule counters are invalid with --strict-scale-up)"
    )
  if aggregate["unavailable_rules"]:
    strict_failures.append(
        f"[{scope_label}] scale-up unavailable_rules="
        f"{aggregate['unavailable_rules']} "
        "(counters required with --strict-scale-up)"
    )
  if not aggregate["ir_l25_marker_modules"]:
    strict_failures.append(
        f"[{scope_label}] scale-up ir_l25_marker_modules is empty "
        "(must be non-empty with --strict-scale-up)"
    )
  return strict_failures


def build_scale_up_report(
    corpora: dict[str, dict[str, Any]],
    *,
    stats_paths_by_label: dict[str, list[Path]],
    log_paths_by_label: dict[str, list[Path]],
    preloaded_corpora: dict[str, dict[str, Any]] | None = None,
    extra_stats_paths: Iterable[Path] = (),
    extra_log_paths: Iterable[Path] = (),
    strict: bool = False,
) -> tuple[dict[str, Any], list[str]]:
  """Build the Scale-Up Phase 0 diagnostics across corpora.

  Per-corpus `dead_pass_counters` always reflect each corpus's own counters.
  Cross-corpus `aggregate` sums fired counts for `TRACKED_SCALE_UP_RULES` and
  collects `ir_l25_marker_modules`; `--strict-scale-up` enforces zero
  non-Tier-D volatile/descriptor loads per corpus plus non-dead, available
  tracked rules and non-empty `ir_l25_marker_modules` globally.

  Returns `(scale_up_report, strict_failures)`. Callers only enforce
  `strict_failures` when `--strict-scale-up` is explicitly requested.
  """
  by_corpus: dict[str, dict[str, Any]] = {}
  if preloaded_corpora:
    for label, entry in preloaded_corpora.items():
      by_corpus[label] = entry

  for label, c in sorted(corpora.items()):
    dump_dir = Path(c["dump_dir"])
    ll_files = sorted(
        p for p in dump_dir.glob("*.ll")
        if p.is_file() and not p.name.endswith(".pre.ll")
    )
    dir_stats = list(dump_dir.glob("jit_stats*.json")) + list(
        dump_dir.glob("jit_stats*.jsonl")
    )
    # Use only dump-dir jit_stats*.json[l] for compilation-tier lookup so
    # custom Scale-Up --stats-json files need not follow the kernels schema.
    _js, tiers_by_name, _rows = _load_jit_stats_full(dir_stats)

    vol_total = 0
    vol_in_loops = 0
    vol_in_loops_non_tier_d = 0
    vol_by_file: dict[str, dict[str, Any]] = {}

    desc_total = 0
    desc_dom_latch = 0
    desc_cond = 0
    desc_cold_bb = 0
    desc_non_tier_d = 0
    desc_dom_latch_ntd = 0
    desc_cond_ntd = 0
    desc_cold_bb_ntd = 0
    desc_clob = 0
    desc_clob_call = 0
    desc_aliased_store = 0
    desc_clob_ntd = 0
    desc_clob_call_ntd = 0
    desc_aliased_store_ntd = 0
    desc_by_file: dict[str, dict[str, Any]] = {}

    l25_prefetch_calls = 0
    l25_prefetch_mods: list[str] = []
    l25_mbuf_meta_mods: list[str] = []
    l25_mbuf_label_fns: list[str] = []
    l25_amac_sm_fns: list[str] = []
    l25_ir_marker_mods: list[str] = []
    gp_active_mods: list[str] = []
    gp_ht_kernel_mods: list[str] = []
    gp_ir_fns: list[str] = []

    for ll_path in ll_files:
      stem = ll_path.name[:-3]
      is_tier_d = tiers_by_name.get(stem) == {"D"}
      post_ir = ll_path.read_text(encoding="utf-8", errors="replace")
      non_clob_callees, non_clob_groups = _parse_module_fn_attrs(post_ir)

      file_vol_total = 0
      file_vol_loops = 0
      file_vol_fns: dict[str, dict[str, int]] = {}

      file_desc_total = 0
      file_desc_dom = 0
      file_desc_cond = 0
      file_desc_cold = 0
      file_desc_clobbered = 0
      file_desc_clobbered_call = 0
      file_desc_aliased_store = 0
      file_desc_fns: dict[str, dict[str, Any]] = {}

      for fn_name, hdr, body in _iter_ir_functions_with_header(post_ir):
        vc = _count_volatile_loads_in_fn(body)
        if vc["total"] > 0:
          file_vol_total += vc["total"]
          file_vol_loops += vc["in_loops"]
          file_vol_fns[fn_name] = vc

        dc = _find_unhoisted_descriptor_loads(
            hdr,
            body,
            non_clobbering_callees=non_clob_callees,
            non_clobbering_attr_groups=non_clob_groups,
        )
        file_desc_clobbered += dc["clobbered_or_aliased"]
        file_desc_clobbered_call += dc["clobbered_by_call"]
        file_desc_aliased_store += dc["aliased_by_store"]
        if dc["total"] > 0:
          file_desc_total += dc["total"]
          file_desc_dom += dc["dominates_latch"]
          file_desc_cond += dc["conditional_in_loop"]
          file_desc_cold += dc["in_cold_bb"]
          file_desc_fns[fn_name] = dc

      if file_vol_total > 0:
        vol_total += file_vol_total
        vol_in_loops += file_vol_loops
        if not is_tier_d:
          vol_in_loops_non_tier_d += file_vol_loops
        entry: dict[str, Any] = {
            "total": file_vol_total,
            "in_loops": file_vol_loops,
            "functions": file_vol_fns,
        }
        if is_tier_d:
          entry["tier"] = "D"
        vol_by_file[stem] = entry

      if file_desc_clobbered > 0:
        desc_clob += file_desc_clobbered
        desc_clob_call += file_desc_clobbered_call
        desc_aliased_store += file_desc_aliased_store
        if not is_tier_d:
          desc_clob_ntd += file_desc_clobbered
          desc_clob_call_ntd += file_desc_clobbered_call
          desc_aliased_store_ntd += file_desc_aliased_store

      if file_desc_total > 0:
        desc_total += file_desc_total
        desc_dom_latch += file_desc_dom
        desc_cond += file_desc_cond
        desc_cold_bb += file_desc_cold
        if not is_tier_d:
          desc_non_tier_d += file_desc_total
          desc_dom_latch_ntd += file_desc_dom
          desc_cond_ntd += file_desc_cond
          desc_cold_bb_ntd += file_desc_cold
        entry = {
            "total": file_desc_total,
            "dominates_latch": file_desc_dom,
            "conditional_in_loop": file_desc_cond,
            "in_cold_bb": file_desc_cold,
            "clobbered_or_aliased": file_desc_clobbered,
            "clobbered_by_call": file_desc_clobbered_call,
            "aliased_by_store": file_desc_aliased_store,
            "functions": file_desc_fns,
        }
        if is_tier_d:
          entry["tier"] = "D"
        desc_by_file[stem] = entry

      if not is_tier_d:
        lm = _detect_l25_ir_markers(post_ir)
        l25_prefetch_calls += lm["prefetch_calls"]
        if lm["prefetch_calls"] > 0:
          l25_prefetch_mods.append(stem)
        if lm["has_mbuf_metadata"]:
          l25_mbuf_meta_mods.append(stem)
        for fn_name in lm["mbuf_label_fns"]:
          l25_mbuf_label_fns.append(f"{stem}:{fn_name}")
        for fn_name in lm["amac_state_machine_fns"]:
          l25_amac_sm_fns.append(f"{stem}:{fn_name}")
        if lm["has_l25_ir_marker"]:
          l25_ir_marker_mods.append(stem)
        if _classify_module_kind(stem) == "ht_probe":
          gp_ht_kernel_mods.append(stem)
        gm = _detect_l29_gp_markers(post_ir)
        for fn_name in gm["gp_fns"]:
          gp_ir_fns.append(f"{stem}:{fn_name}")
        if gm["has_l29_gp_marker"]:
          gp_active_mods.append(stem)

    dead_pass_info = _parse_scale_up_stats_and_logs(
        dir_stats + stats_paths_by_label.get(label, []),
        log_paths_by_label.get(label, []),
    )
    l25_stats = dead_pass_info["l25_stats"]
    l25_stats_available = bool(l25_stats) or (
        dead_pass_info["counters"]["L25"] is not None
    )
    l25_fired_count = (
        dead_pass_info["counters"]["L25"]
        if dead_pass_info["counters"]["L25"] is not None
        else None
    )
    l25_info = {
        "stats_status": "available" if l25_stats_available else "unavailable",
        "stats_count": l25_fired_count,
        "amac_loops_lowered": l25_stats.get("amac_loops_lowered"),
        "micro_buffers_inserted": l25_stats.get("micro_buffers_inserted"),
        "ir_prefetch_calls": l25_prefetch_calls,
        "ir_prefetch_modules": l25_prefetch_mods,
        "ir_mbuf_metadata_modules": l25_mbuf_meta_mods,
        "ir_mbuf_label_fns": l25_mbuf_label_fns,
        "ir_amac_state_machine_fns": l25_amac_sm_fns,
        "ir_l25_marker_modules": l25_ir_marker_mods,
        "present": bool(
            (l25_fired_count or 0) > 0 or l25_ir_marker_mods
        ),
    }

    c_totals = c.get("totals") or {}
    simd_rows = int(c_totals.get("simd_executed_rows", 0))
    total_rows = int(c_totals.get("executed_rows_total", 0))
    simd_rows_info = {
        "simd_rows": simd_rows,
        "total_rows": total_rows,
        "pct": (
            round(100.0 * simd_rows / total_rows, 2) if total_rows > 0 else None
        ),
    }
    avg_rows_info = _js.get("avg_rows_per_jit_call") or {
        bk: {"rows": 0, "calls": 0, "avg": None}
        for bk in ("overall", "group_agg", "ht_probe")
    }
    gp_ht_set = set(gp_ht_kernel_mods)
    gp_active_ht = sum(1 for mod in gp_active_mods if mod in gp_ht_set)
    gp_info = {
        "active_modules": gp_active_mods,
        "active_count": len(gp_active_mods),
        "active_ht_count": gp_active_ht,
        "ht_kernel_modules": gp_ht_kernel_mods,
        "ht_kernel_count": len(gp_ht_kernel_mods),
        "pct_of_ht_kernels": (
            round(100.0 * gp_active_ht / len(gp_ht_kernel_mods), 2)
            if gp_ht_kernel_mods
            else None
        ),
        "ir_gp_fns": gp_ir_fns,
    }
    c_em = c.get("explain_materialization") or {}
    if int(c_em.get("files_read", 0)) > 0 and isinstance(
        c_em.get("interpreted_heavy_stages"), dict
    ):
      heavy_stages_info = dict(c_em["interpreted_heavy_stages"])
    elif log_paths_by_label.get(label):
      heavy_stages_info = _parse_interpreted_heavy_stages_from_paths(
          log_paths_by_label[label]
      )
    else:
      heavy_stages_info = _empty_interpreted_heavy_stages()

    by_corpus[label] = {
        "hot_loop_load_volatile": {
            "total": vol_total,
            "in_loops": vol_in_loops,
            "in_loops_non_tier_d": vol_in_loops_non_tier_d,
            "by_file": vol_by_file,
        },
        "unhoisted_descriptor_loads": {
            "total": desc_total,
            "non_tier_d_total": desc_non_tier_d,
            "dominates_latch": desc_dom_latch,
            "conditional_in_loop": desc_cond,
            "in_cold_bb": desc_cold_bb,
            "non_tier_d_dominates_latch": desc_dom_latch_ntd,
            "non_tier_d_conditional_in_loop": desc_cond_ntd,
            "non_tier_d_in_cold_bb": desc_cold_bb_ntd,
            "clobbered_or_aliased": desc_clob,
            "clobbered_by_call": desc_clob_call,
            "aliased_by_store": desc_aliased_store,
            "non_tier_d_clobbered_or_aliased": desc_clob_ntd,
            "non_tier_d_clobbered_by_call": desc_clob_call_ntd,
            "non_tier_d_aliased_by_store": desc_aliased_store_ntd,
            "by_file": desc_by_file,
        },
        "simd_rows_pct": simd_rows_info,
        "avg_rows_per_jit_call": avg_rows_info,
        "gp_active_modules": gp_info,
        "interpreted_heavy_stages": heavy_stages_info,
        "l25_auto_amac_mbuf": l25_info,
        "dead_pass_counters": {
            "tracked_rules": list(TRACKED_SCALE_UP_RULES),
            "counters": dead_pass_info["counters"],
            "sources": dead_pass_info["sources"],
            "dead_passes": dead_pass_info["dead_passes"],
            "unavailable_rules": dead_pass_info["unavailable_rules"],
            "negative_source_rules": dead_pass_info["negative_source_rules"],
            "stats_files_read": dead_pass_info["stats_files_read"],
            "log_files_read": dead_pass_info["log_files_read"],
        },
    }

  extra_sp = list(extra_stats_paths)
  extra_lp = list(extra_log_paths)
  extra_dp = (
      _parse_scale_up_stats_and_logs(extra_sp, extra_lp)
      if (extra_sp or extra_lp)
      else None
  )
  aggregate = _aggregate_scale_up_corpora(
      by_corpus, extra_dead_pass_info=extra_dp
  )
  strict_failures = (
      _evaluate_scale_up_strict(by_corpus, aggregate) if strict else []
  )

  return {
      "mode": "strict" if strict else "report-only",
      "tracked_rules": list(TRACKED_SCALE_UP_RULES),
      "corpora": by_corpus,
      "aggregate": aggregate,
  }, strict_failures


def format_scale_up_report(scale_up_report: dict[str, Any]) -> str:
  """Render the Scale-Up Phase 0 diagnostics section for stdout."""
  lines = [f"scale-up-report [{scale_up_report['mode']}]"]
  for label, su in sorted(scale_up_report["corpora"].items()):
    vl = su["hot_loop_load_volatile"]
    ud = su["unhoisted_descriptor_loads"]
    l25 = su["l25_auto_amac_mbuf"]
    dp = su["dead_pass_counters"]
    lines.append(
        f"  [{label}] hot_loop_load_volatile={vl['in_loops']}"
        f"(non_tier_d={vl['in_loops_non_tier_d']},total={vl['total']})"
        f" unhoisted_descriptor_loads={ud['total']}"
        f"(non_tier_d={ud['non_tier_d_total']},dom_latch={ud['dominates_latch']},"
        f"cond={ud['conditional_in_loop']},cold_bb={ud['in_cold_bb']},"
        f"clobbered={ud.get('clobbered_or_aliased', 0)}"
        f"[call={ud.get('clobbered_by_call', 0)},"
        f"store={ud.get('aliased_by_store', 0)}])"
    )
    for stem, info in sorted(vl["by_file"].items()):
      fn_parts = ", ".join(
          f"{fn}:{fc['in_loops']}/{fc['total']}"
          for fn, fc in sorted(info["functions"].items())
      )
      lines.append(f"    load_volatile: {stem} ({fn_parts})")
    for stem, info in sorted(ud["by_file"].items()):
      fn_parts = ", ".join(
          f"{fn}:{fc['total']}(dom={fc['dominates_latch']},"
          f"cond={fc['conditional_in_loop']},cold={fc['in_cold_bb']},"
          f"clob={fc.get('clobbered_or_aliased', 0)})"
          for fn, fc in sorted(info["functions"].items())
      )
      lines.append(f"    descriptor_load: {stem} ({fn_parts})")
    l25_cnt = (
        str(l25["stats_count"])
        if l25["stats_count"] is not None
        else "unavailable"
    )
    lines.append(
        f"    l25_auto_amac_mbuf: present={l25['present']}"
        f" stats={l25_cnt}"
        f" ir_markers={len(l25['ir_l25_marker_modules'])}"
        f" (prefetch_calls={l25['ir_prefetch_calls']},"
        f" mbuf_meta_mods={len(l25['ir_mbuf_metadata_modules'])},"
        f" mbuf_label_fns={len(l25['ir_mbuf_label_fns'])},"
        f" amac_sm_fns={len(l25['ir_amac_state_machine_fns'])})"
    )
    sr = su.get("simd_rows_pct") or {}
    sr_s = f"{sr['pct']:.1f}%" if sr.get("pct") is not None else "n/a"
    ar = su.get("avg_rows_per_jit_call") or {}
    ga_avg = (ar.get("group_agg") or {}).get("avg")
    ht_avg = (ar.get("ht_probe") or {}).get("avg")
    ga_s = f"{ga_avg:.1f}" if ga_avg is not None else "n/a"
    ht_s = f"{ht_avg:.1f}" if ht_avg is not None else "n/a"
    gp = su.get("gp_active_modules") or {}
    gp_pct = gp.get("pct_of_ht_kernels")
    gp_pct_s = f"{gp_pct:.1f}%" if gp_pct is not None else "n/a"
    hs = su.get("interpreted_heavy_stages") or {}
    hs_s = (
        str(hs["count"])
        if hs.get("status") == "available" and hs.get("count") is not None
        else "unavailable"
    )
    lines.append(
        f"    s1_telemetry: simd_rows_pct={sr_s}"
        f" avg_rows_per_jit_call(group_agg={ga_s},ht_probe={ht_s})"
        f" gp_active_modules={gp.get('active_ht_count', gp.get('active_count', 0))}/"
        f"{gp.get('ht_kernel_count', 0)}({gp_pct_s})"
        f" interpreted_heavy_stages={hs_s}"
        f"(ambig={hs.get('ambiguous_pipelines', 0)})"
    )
    cnt_parts = " ".join(
        f"{r}={'unavailable' if dp['counters'][r] is None else dp['counters'][r]}"
        for r in dp["tracked_rules"]
    )
    lines.append(f"    dead_pass_counters: {cnt_parts}")
    lines.append(
        f"    dead_passes: {dp['dead_passes']}"
        f" unavailable_rules: {dp['unavailable_rules']}"
    )
  agg = scale_up_report.get("aggregate")
  if agg is not None:
    avl = agg["hot_loop_load_volatile"]
    aud = agg["unhoisted_descriptor_loads"]
    agg_cnt_parts = " ".join(
        f"{r}={'unavailable' if agg['counters'][r] is None else agg['counters'][r]}"
        for r in agg["tracked_rules"]
    )
    lines.append(
        f"  [aggregate] hot_loop_load_volatile={avl['in_loops']}"
        f"(non_tier_d={avl['in_loops_non_tier_d']},total={avl['total']})"
        f" unhoisted_descriptor_loads={aud['total']}"
        f"(non_tier_d={aud['non_tier_d_total']},"
        f"dom_latch={aud['dominates_latch']},"
        f"cond={aud['conditional_in_loop']},"
        f"cold_bb={aud['in_cold_bb']},"
        f"clobbered={aud['clobbered_or_aliased']}"
        f"[call={aud['clobbered_by_call']},"
        f"store={aud['aliased_by_store']}])"
        f" ir_l25_marker_modules={len(agg['ir_l25_marker_modules'])}"
    )
    asr = agg.get("simd_rows_pct") or {}
    asr_s = f"{asr['pct']:.1f}%" if asr.get("pct") is not None else "n/a"
    aar = agg.get("avg_rows_per_jit_call") or {}
    aga_avg = (aar.get("group_agg") or {}).get("avg")
    aht_avg = (aar.get("ht_probe") or {}).get("avg")
    aga_s = f"{aga_avg:.1f}" if aga_avg is not None else "n/a"
    aht_s = f"{aht_avg:.1f}" if aht_avg is not None else "n/a"
    agp = agg.get("gp_active_modules") or {}
    agp_pct = agp.get("pct_of_ht_kernels")
    agp_pct_s = f"{agp_pct:.1f}%" if agp_pct is not None else "n/a"
    ahs = agg.get("interpreted_heavy_stages") or {}
    ahs_s = (
        str(ahs["count"])
        if ahs.get("status") == "available" and ahs.get("count") is not None
        else "unavailable"
    )
    lines.append(
        f"    s1_telemetry: simd_rows_pct={asr_s}"
        f" avg_rows_per_jit_call(group_agg={aga_s},ht_probe={aht_s})"
        f" gp_active_modules={agp.get('active_ht_count', agp.get('active_count', 0))}/"
        f"{agp.get('ht_kernel_count', 0)}({agp_pct_s})"
        f" interpreted_heavy_stages={ahs_s}"
        f"(ambig={ahs.get('ambiguous_pipelines', 0)})"
    )
    lines.append(f"    dead_pass_counters: {agg_cnt_parts}")
    lines.append(
        f"    dead_passes: {agg['dead_passes']}"
        f" unavailable_rules: {agg['unavailable_rules']}"
    )
  return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(
      description="LLVM IR, object disassembly, and JIT stats gate (plan §7.2)."
  )
  parser.add_argument(
      "--dump-dir",
      action="append",
      default=[],
      help="TINYLAMB_JIT_DUMP_DIR path or `<label>=<path>` (repeatable; labels: "
      "jit_test, sql, tpcds, const_div, default). Required unless "
      "--aggregate-scale-up is given.",
  )
  parser.add_argument(
      "--stats",
      action="append",
      type=Path,
      default=[],
      help="Extra jit_stats JSON/JSONL file or directory (requires a single "
      "--dump-dir; for multiple corpora, place jit_stats*.json[l] inside each "
      "dump directory).",
  )
  parser.add_argument(
      "--gate",
      choices=GATES,
      default=None,
      help="Enforce plan §7.2 thresholds for this gate (omit for report-only).",
  )
  parser.add_argument(
      "--scope",
      choices=SCOPES,
      default="all",
      help="Metric scope for unlabeled `default` dump dir (default: all).",
  )
  parser.add_argument(
      "--baseline",
      type=Path,
      default=None,
      help="Prior JSON report for monotonic regression checks.",
  )
  parser.add_argument("--root", type=Path, default=ROOT, help="Repository root.")
  parser.add_argument(
      "--skip-source-scan",
      action="store_true",
      help="Skip scanning production C++ for MemoryEffects::unknown.",
  )
  parser.add_argument(
      "--skip-objdump",
      action="store_true",
      help="Skip disassembling .o files (IR-only inspection).",
  )
  parser.add_argument(
      "--llvm-objdump",
      default=None,
      help="Path to llvm-objdump (default: llvm-objdump-23 / llvm-objdump).",
  )
  parser.add_argument(
      "--mca",
      action="store_true",
      help="Record optional llvm-mca-23 summary for largest hot functions.",
  )
  parser.add_argument("--llvm-mca", default=None, help="Path to llvm-mca.")
  parser.add_argument(
      "--mca-limit",
      type=int,
      default=5,
      help="Max hot functions per corpus to pass to llvm-mca (default: 5).",
  )
  parser.add_argument(
      "--allow-missing-stats",
      action="store_true",
      help="Do not fail when jit_stats*.json[l] is absent (pre-P0 dumps only).",
  )
  parser.add_argument(
      "--check-dead-in-jit-test",
      action="store_true",
      help="Also fail on compiled>0 && executed==0 inside jit_test-labeled dir.",
  )
  parser.add_argument(
      "--require-vpcompress",
      action="store_true",
      help="Require vpcompress > 0 at G1+ even if +avx512f is absent in .ll.",
  )
  parser.add_argument(
      "--strict-per-fn-rsp",
      action="store_true",
      help="At G1+, also require every non-Tier-D hot fn (>=20 insns) to have "
      "(%%rsp) < 5%% (overrides --max-per-fn-rsp and G5 default 0.08).",
  )
  parser.add_argument(
      "--max-per-fn-rsp",
      type=float,
      default=None,
      help="At G1+, maximum per-function non-Tier-D hot-fn (%%rsp) ratio "
      "(default: 0.08 at G5, disabled at G1-G4; 0 disables).",
  )
  parser.add_argument(
      "--require-ht-probe",
      action="store_true",
      help="Require >= 1 executed compiled join-probe module (F1/L7).",
  )
  parser.add_argument(
      "--require-narrow-lanes",
      action="store_true",
      help="Require >= 1 module keeping C4 narrow <N x i8/i16/i32> lanes.",
  )
  parser.add_argument(
      "--require-encoded-reads",
      action="store_true",
      help="Require >= 1 non-Tier-D encoded-domain LambLoop module (C3/S1-S5).",
  )
  parser.add_argument(
      "--require-window-stage",
      action="store_true",
      help="Require >= 1 non-Tier-D compiled Window stage module (F5/K6).",
  )
  parser.add_argument(
      "--require-sort-stage",
      action="store_true",
      help="Require >= 1 non-Tier-D compiled Sort/TopN stage module (K15).",
  )
  parser.add_argument(
      "--require-filter-reduce-fusion",
      action="store_true",
      help="Require --explain-log with fused_filter_reduce_batches > 0 "
      "(P1-2(a) Filter -> Reduce fusion fired on real SQL).",
  )
  parser.add_argument(
      "--require-zero-probe-fallback",
      action="store_true",
      help="Require --explain-log with ht_probe_llvm_rows > 0 and "
      "ht_probe_cpp_fallback_rows == 0.",
  )
  parser.add_argument(
      "--require-lazy-ht-probe",
      action="store_true",
      help="Require per-layout lazy single-function JitHtProbeStage modules "
      "(<=1 fn/module) and compile latency <= --max-ht-probe-compile-ms.",
  )
  parser.add_argument(
      "--max-ht-probe-compile-ms",
      type=float,
      default=50.0,
      help="Maximum per-module JitHtProbeStage compile latency in ms at G5 "
      "or with --require-lazy-ht-probe (default: 50.0; 0 disables).",
  )
  parser.add_argument(
      "--max-fns-per-module",
      type=int,
      default=None,
      help="Override maximum defined functions per non-Tier-D module for "
      "capped module kinds at G5 (default: per-kind caps — 1 for "
      "reduce/group_agg/ht_probe/enc_codec, 2 for window, 3 for sort; "
      "0 disables).",
  )
  parser.add_argument(
      "--max-module-compile-ms",
      type=float,
      default=None,
      help="Override per-module compile latency ceiling in ms across ALL "
      "non-Tier-D module kinds at G5 (default: calibrated per-kind ceilings; "
      "0 disables).",
  )
  parser.add_argument(
      "--require-ht-window-alias-scope",
      action="store_true",
      help="Require !alias.scope metadata on all non-Tier-D ht_probe and "
      "window modules (Wave 7 P2-1/P2-3 readiness).",
  )
  parser.add_argument(
      "--forbid-numeric-ptrtoint",
      action="store_true",
      help="Also forbid non-alignment ptrtoint in NUMERIC scalar_stage "
      "modules (Wave 7 P2-2 readiness).",
  )
  parser.add_argument(
      "--require-group-agg-no-inv-reload",
      action="store_true",
      help="Require hot_loop_invariant_reloads_group_agg == 0 at G1+ "
      "(enforced by default at G5; retained as a no-op alias at G5).",
  )
  parser.add_argument(
      "--explain-log",
      action="append",
      default=[],
      help="Optional EXPLAIN [ANALYZE] output file(s), as `<path>` or "
      "`<label>=<path>` for multi-corpus runs.",
  )
  parser.add_argument(
      "--scale-up-report",
      action="store_true",
      help="Emit report-only Scale-Up Phase 0 diagnostics "
      "(hot_loop_load_volatile, unhoisted_descriptor_loads, "
      "l25_auto_amac_mbuf, dead_pass_counters) without changing gate exit code.",
  )
  parser.add_argument(
      "--strict-scale-up",
      action="store_true",
      help="Enforce Scale-Up diagnostics (fail if hot_loop_load_volatile > 0, "
      "unhoisted_descriptor_loads > 0, or any tracked rule is dead/missing). "
      "Disabled by default; implies --scale-up-report.",
  )
  parser.add_argument(
      "--stats-json",
      action="append",
      default=[],
      help="Optional Scale-Up stats JSON/JSONL file(s), as `<path>` or "
      "`<label>=<path>` (read in report-only/strict Scale-Up mode).",
  )
  parser.add_argument(
      "--stats-log",
      action="append",
      default=[],
      help="Optional Scale-Up stats/explain log file(s), as `<path>` or "
      "`<label>=<path>` (parsed for rule counters like `L25=0` and "
      "`partition_chains=<w>/<p>`).",
  )
  parser.add_argument(
      "--aggregate-scale-up",
      nargs="+",
      action="extend",
      type=Path,
      default=[],
      help="Saved check_jit_ir_gate JSON report(s) (or standalone "
      "scale_up_report JSON) to aggregate across corpora (implies "
      "--scale-up-report; combines with optional --dump-dir, --stats-json, "
      "and --stats-log).",
  )
  parser.add_argument(
      "--json",
      type=Path,
      default=None,
      help="Write machine-readable JSON report to this path.",
  )
  args = parser.parse_args(argv)

  objdump_bin = None
  if not args.skip_objdump:
    objdump_bin = _find_tool(
        args.llvm_objdump, ("llvm-objdump-23", "llvm-objdump-21", "llvm-objdump")
    )
  mca_bin = None
  if args.mca:
    mca_bin = _find_tool(args.llvm_mca, ("llvm-mca-23", "llvm-mca-21", "llvm-mca"))

  has_aggregate = bool(args.aggregate_scale_up)
  want_scale_up = bool(
      args.scale_up_report or args.strict_scale_up or has_aggregate
  )

  if not args.dump_dir and not has_aggregate:
    print(
        "jit-ir-gate error: at least one --dump-dir or --aggregate-scale-up "
        "argument is required",
        file=sys.stderr,
    )
    return 2

  if args.gate is not None and not args.dump_dir:
    print(
        "jit-ir-gate error: --gate requires at least one --dump-dir",
        file=sys.stderr,
    )
    return 2

  if (args.stats_json or args.stats_log) and not want_scale_up:
    print(
        "jit-ir-gate error: --stats-json and --stats-log require "
        "--scale-up-report, --strict-scale-up, or --aggregate-scale-up",
        file=sys.stderr,
    )
    return 2

  if args.stats and len(args.dump_dir) > 1:
    print(
        "jit-ir-gate error: --stats cannot be combined with multiple "
        "--dump-dir arguments; place jit_stats*.json[l] inside each dump dir",
        file=sys.stderr,
    )
    return 2

  extra_stats: list[Path] = []
  for sp in args.stats:
    if sp.is_dir():
      extra_stats.extend(sorted(sp.glob("jit_stats*.json")))
      extra_stats.extend(sorted(sp.glob("jit_stats*.jsonl")))
    else:
      extra_stats.append(sp)

  def _parse_labeled_paths(
      raw_items: list[str],
  ) -> tuple[dict[str, list[Path]], list[Path]]:
    by_lbl: dict[str, list[Path]] = defaultdict(list)
    unlabeled: list[Path] = []
    for raw_item in raw_items:
      if "=" in raw_item and not Path(raw_item).exists():
        ilabel, ipath = raw_item.split("=", 1)
        by_lbl[ilabel.strip()].append(Path(ipath))
      else:
        unlabeled.append(Path(raw_item))
    return by_lbl, unlabeled

  explain_by_label, unlabeled_explains = _parse_labeled_paths(args.explain_log)
  stats_json_by_label, unlabeled_stats_json = _parse_labeled_paths(
      args.stats_json
  )
  stats_log_by_label, unlabeled_stats_log = _parse_labeled_paths(args.stats_log)

  dump_dir_entries: list[tuple[str, Path]] = []
  dump_labels: set[str] = set()
  for raw in args.dump_dir:
    label, dpath = _parse_dump_dir_arg(raw)
    if not dpath.is_dir():
      print(f"jit-ir-gate error: dump dir not found: {dpath}", file=sys.stderr)
      return 2
    if label in dump_labels:
      print(
          f"jit-ir-gate error: duplicate dump-dir label {label!r}",
          file=sys.stderr,
      )
      return 2
    dump_labels.add(label)
    dump_dir_entries.append((label, dpath))

  if len(dump_dir_entries) > 1 and not has_aggregate:
    if unlabeled_stats_json:
      print(
          "jit-ir-gate error: unlabeled --stats-json cannot be combined with "
          "multiple --dump-dir arguments; use <label>=<path>",
          file=sys.stderr,
      )
      return 2
    if unlabeled_stats_log:
      print(
          "jit-ir-gate error: unlabeled --stats-log cannot be combined with "
          "multiple --dump-dir arguments; use <label>=<path>",
          file=sys.stderr,
      )
      return 2

  if want_scale_up:
    for su_lbl in sorted(stats_json_by_label):
      if su_lbl not in dump_labels:
        print(
            f"jit-ir-gate error: unknown --stats-json label {su_lbl!r} "
            f"(expected one of {sorted(dump_labels)})",
            file=sys.stderr,
        )
        return 2
    for su_lbl in sorted(stats_log_by_label):
      if su_lbl not in dump_labels:
        print(
            f"jit-ir-gate error: unknown --stats-log label {su_lbl!r} "
            f"(expected one of {sorted(dump_labels)})",
            file=sys.stderr,
        )
        return 2
    for sp in unlabeled_stats_json:
      if not sp.is_file():
        print(f"jit-ir-gate error: stats JSON not found: {sp}", file=sys.stderr)
        return 2
    for su_lbl, su_paths in sorted(stats_json_by_label.items()):
      for sp in su_paths:
        if not sp.is_file():
          print(
              f"jit-ir-gate error: stats JSON not found ({su_lbl}): {sp}",
              file=sys.stderr,
          )
          return 2
    for lp in unlabeled_stats_log:
      if not lp.is_file():
        print(f"jit-ir-gate error: stats log not found: {lp}", file=sys.stderr)
        return 2
    if has_aggregate:
      for ep in unlabeled_explains:
        if not ep.is_file():
          print(
              f"jit-ir-gate error: explain log not found: {ep}",
              file=sys.stderr,
          )
          return 2
    for su_lbl, lps in sorted(stats_log_by_label.items()):
      for lp in lps:
        if not lp.is_file():
          print(
              f"jit-ir-gate error: stats log not found ({su_lbl}): {lp}",
              file=sys.stderr,
          )
          return 2

  preloaded_corpora: dict[str, dict[str, Any]] = {}
  used_labels: set[str] = set(dump_labels)
  seen_agg_paths: set[Path] = set()
  for agg_path in args.aggregate_scale_up:
    if not agg_path.is_file():
      print(
          f"jit-ir-gate error: scale-up report not found: {agg_path}",
          file=sys.stderr,
      )
      return 2
    resolved_agg = agg_path.resolve()
    if resolved_agg in seen_agg_paths:
      print(
          f"jit-ir-gate error: duplicate --aggregate-scale-up report: "
          f"{agg_path}",
          file=sys.stderr,
      )
      return 2
    seen_agg_paths.add(resolved_agg)
    try:
      loaded = _load_scale_up_report_file(agg_path)
    except (json.JSONDecodeError, ValueError, TypeError, OSError) as exc:
      print(
          f"jit-ir-gate error: invalid scale-up report {agg_path}: {exc}",
          file=sys.stderr,
      )
      return 2
    for orig_lbl, entry in loaded.items():
      target_lbl = orig_lbl
      if target_lbl in used_labels:
        base_lbl = f"{orig_lbl}:{agg_path.stem}"
        target_lbl = base_lbl
        suffix = 2
        while target_lbl in used_labels:
          target_lbl = f"{base_lbl}_{suffix}"
          suffix += 1
      used_labels.add(target_lbl)
      preloaded_corpora[target_lbl] = entry

  corpora: dict[str, dict[str, Any]] = {}
  su_stats_paths_by_label: dict[str, list[Path]] = {}
  su_log_paths_by_label: dict[str, list[Path]] = {}
  for label, dpath in dump_dir_entries:
    corpus_explains = list(explain_by_label.get(label, ()))
    corpus_stats_json = list(stats_json_by_label.get(label, ()))
    corpus_stats_log = list(stats_log_by_label.get(label, ()))
    if len(dump_dir_entries) == 1 and not has_aggregate:
      corpus_explains.extend(unlabeled_explains)
      corpus_stats_json.extend(unlabeled_stats_json)
      corpus_stats_log.extend(unlabeled_stats_log)
    su_stats_paths_by_label[label] = (
        (list(extra_stats) if len(dump_dir_entries) == 1 else [])
        + corpus_stats_json
    )
    su_log_paths_by_label[label] = corpus_explains + corpus_stats_log
    corpora[label] = analyze_dump_dir(
        label,
        dpath,
        objdump_bin=objdump_bin,
        mca_bin=mca_bin,
        mca_limit=args.mca_limit,
        extra_stats_paths=extra_stats if len(dump_dir_entries) == 1 else (),
        explain_paths=corpus_explains,
    )

  extra_agg_stats = list(unlabeled_stats_json) if has_aggregate else []
  extra_agg_logs = (
      list(unlabeled_explains) + list(unlabeled_stats_log)
      if has_aggregate
      else []
  )

  mem_effects = (
      None
      if (args.skip_source_scan or not corpora)
      else scan_memory_effects_unknown(args.root)
  )
  baseline = (
      json.loads(args.baseline.read_text(encoding="utf-8"))
      if args.baseline is not None
      else None
  )

  failures: list[str] = []
  notes: list[str] = []
  if args.gate is not None:
    failures, notes = evaluate_gate(
        args.gate,
        corpora,
        mem_effects,
        scope=args.scope,
        baseline=baseline,
        allow_missing_stats=args.allow_missing_stats,
        check_dead_in_jit_test=args.check_dead_in_jit_test,
        require_vpcompress=args.require_vpcompress,
        strict_per_fn_rsp=args.strict_per_fn_rsp,
        max_per_fn_rsp=args.max_per_fn_rsp,
        require_ht_probe=args.require_ht_probe,
        require_narrow_lanes=args.require_narrow_lanes,
        require_encoded_reads=args.require_encoded_reads,
        require_window_stage=args.require_window_stage,
        require_sort_stage=args.require_sort_stage,
        require_zero_probe_fallback=args.require_zero_probe_fallback,
        require_lazy_ht_probe=args.require_lazy_ht_probe,
        max_ht_probe_compile_ms=args.max_ht_probe_compile_ms,
        max_fns_per_module=args.max_fns_per_module,
        max_module_compile_ms=args.max_module_compile_ms,
        require_ht_window_alias_scope=args.require_ht_window_alias_scope,
        forbid_numeric_ptrtoint=args.forbid_numeric_ptrtoint,
        require_filter_reduce_fusion=args.require_filter_reduce_fusion,
        require_group_agg_no_inv_reload=args.require_group_agg_no_inv_reload,
    )

  scale_up_report: dict[str, Any] | None = None
  if want_scale_up:
    for su_lbl, su_paths in sorted(su_stats_paths_by_label.items()):
      for sp in su_paths:
        if not sp.is_file():
          print(
              f"jit-ir-gate error: stats JSON not found ({su_lbl}): {sp}",
              file=sys.stderr,
          )
          return 2
    try:
      scale_up_report, su_failures = build_scale_up_report(
          corpora,
          stats_paths_by_label=su_stats_paths_by_label,
          log_paths_by_label=su_log_paths_by_label,
          preloaded_corpora=preloaded_corpora,
          extra_stats_paths=extra_agg_stats,
          extra_log_paths=extra_agg_logs,
          strict=args.strict_scale_up,
      )
    except (json.JSONDecodeError, ValueError, TypeError, OSError) as exc:
      print(
          f"jit-ir-gate error: invalid stats input: {exc}",
          file=sys.stderr,
      )
      return 2
    if args.strict_scale_up:
      failures.extend(su_failures)

  report = {
      "schema": 1,
      "ok": not failures,
      "gate": args.gate,
      "scope": args.scope,
      "memory_effects_unknown": mem_effects,
      "corpora": corpora,
      "notes": notes,
      "failures": failures,
  }
  if scale_up_report is not None:
    report["scale_up_report"] = scale_up_report

  if args.json is not None:
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

  print(format_summary(report))
  if scale_up_report is not None:
    print(format_scale_up_report(scale_up_report))
  return 0 if not failures else 1


if __name__ == "__main__":
  raise SystemExit(main())
