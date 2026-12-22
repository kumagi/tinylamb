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
"""wiring-lint: static 0-caller, write-only, and never-written API/field gate.

Prevents the "v3" failure mode where public optimizer, Lamb-IR, JIT, or storage
APIs and fact/hint/property fields are added and unit-tested without any
production caller, reader, or writer.

Scans production C++ files (excluding tests, fuzzers, benchmarks, `benchmark/`,
`tools/`, `scripts/`, `docs/`, and `build*`) for symbols declared in the
governed headers (`GOVERNED_HEADERS`):

  - `zero_caller`:   public free function, method, class/struct, or type alias
                     with 0 non-test production references outside its own
                     declaration/definition (and `*ForTest` symbols with 0 test
                     references).
  - `write_only`:    public data field on a governed struct that is written in
                     production code (outside its declaration) but has 0 reads
                     in production code (or 0 reads outside its owner files for
                     `external_read_structs`, excluding `operator==`/`+=`/`<=>`
                     in the declaring header).
  - `unused_field`:  public data field on a governed struct with 0 production
                     writes and 0 production reads (outside its declaration and
                     trivial equality/accumulation operators).
  - `never_written`: public input/data field on a struct listed in
                     `require_write_fields` that is read in production code
                     but never written (always stays at its default value).

Also supports `--forbid-pipeline-datachunk` (automatically enabled when
`--phase >= 1`) to forbid `DataChunk` references inside
`executor/detail/pipeline/` outside the two boundary adapter files
(`TileViewFromDataChunk` / `MaterializeTileToDataChunk`).

Temporary debt lives in `DEFAULT_ALLOWLIST` with a `due_phase` in `0..4`
(target: 0 entries at G4 / `--phase 4`). Passing `--phase N` fails on every
allowlist entry with `due_phase <= N`. Passing `--strict-stale` fails on any
allowlist entry whose symbol is no longer flagged (deleted or wired).
"""

from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import dataclasses
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Iterable

SCRIPT_DIR = Path(__file__).resolve().parent
ROOT = SCRIPT_DIR.parent

MAX_DUE_PHASE = 4  # G4 requires 0 remaining allowlist entries.
MAX_DATACHUNK_ADAPTER_FILES = 2

IGNORED_PREFIXES = ("scripts/", "docs/", ".git/", "benchmark/", "tools/", "lean/", "tlaplus/")
BUILD_DIR_RE = re.compile(r"^(?:cmake-)?build(?:$|[-_.])")
NON_PROD_RE = re.compile(r"(?:_test|_fuzzer|_benchmark|(^|/)test_util\.)")
TEST_FILE_RE = re.compile(r"(?:_test|_fuzzer)")

PIPELINE_DIR = "executor/detail/pipeline/"
DEFAULT_DATACHUNK_ADAPTER_FILES = frozenset({
    "executor/detail/pipeline/tile_view_adapter.hpp",
    "executor/detail/pipeline/tile_view_adapter.cpp",
})
DATACHUNK_RE = re.compile(r"\bDataChunk\b")
INCLUDE_RE = re.compile(r'^\s*#\s*include\s*"([^"]+)"', re.M)

# Fast single-pass C++ comment and string/char literal stripper (preserves
# newlines and handles raw string literals and digit separators).
_CPP_TOKEN_RE = re.compile(
    r"""
    //[^\n]*                                          # line comment
    | /\*[\s\S]*?\*/                                  # block comment
    | (?:u8|u|U|L)?R"([^\s()\\]{0,16})\([\s\S]*?\)\1" # raw string literal
    | (?:u8|u|U|L)?"(?:\\.|[^"\\\n])*"                # normal string literal
    | (?<!\w)(?:u8|u|U|L)?'(?:\\.|[^'\\\n])+'         # char literal (not 1'000)
    """,
    re.VERBOSE,
)
_LINE_SPLICE_RE = re.compile(r"\\\r?\n")


def strip_comments_and_strings(text: str) -> str:
  """Blank C++ comments and string/char literals while preserving newlines."""
  if "\\" in text:
    text = _LINE_SPLICE_RE.sub("", text)

  def _repl(m: re.Match[str]) -> str:
    tok = m.group(0)
    if tok.startswith("//"):
      return ""
    if tok.startswith("/*"):
      return "\n" * tok.count("\n")
    if tok.endswith("'"):
      return "''"
    return '""' + ("\n" * tok.count("\n"))

  return _CPP_TOKEN_RE.sub(_repl, text)


@dataclasses.dataclass(frozen=True)
class HeaderSpec:
  """Configuration for one governed header."""

  path: str
  # Companion implementation files belonging to the same module (excluded when
  # checking `external_read_structs` or `require_external_callers`).
  owner_files: tuple[str, ...] = ()
  # If non-empty, only inspect these top-level/nested class or struct names
  # (plus free functions if `check_free_funcs` is True). Empty => all public.
  only_types: frozenset[str] = frozenset()
  check_free_funcs: bool = True
  check_methods: bool = True
  # Public structs whose non-static data fields are checked for write-only /
  # unused. If None, defaults to all inspected structs (not classes with
  # private fields).
  field_structs: frozenset[str] | None = None
  # Structs whose fields must be READ outside `owner_files` (catches producer-
  # internal-only reads such as stats counters or advisory hint structs).
  external_read_structs: frozenset[str] = frozenset()
  # Public types (classes/structs) whose type-name itself must be referenced
  # outside the declaring header (catches dead adapter classes like DpHypSolver
  # and never-instantiated structs like ReprFacts).
  check_type_names: frozenset[str] = frozenset()
  # Public `using Name = ...;` aliases that must be referenced outside the
  # declaring header.
  check_aliases: bool = False
  # If True, free functions/methods must have >= 1 caller outside `owner_files`
  # (not merely called internally by another function in the same .cpp).
  require_external_callers: bool = False
  # Specific `Type::field` names that must have >= 1 production write outside
  # the declaring header (catches read-only default-valued inputs like est_ndv).
  require_write_fields: frozenset[str] = frozenset()
  # Skip checking `zero_caller` for methods of these types (e.g. when only
  # checking specific fields or when a type is an adapter checked as a whole).
  skip_method_types: frozenset[str] = frozenset()
  # If True, only count field reads/writes in candidate files whose stripped
  # source also names the field's enclosing type (avoids collisions with
  # identically named fields on unrelated structs, e.g. `passes_.partition_chains`),
  # and require the qualified name (`Outer::Inner`) when matching nested
  # `type`/`alias` entries (e.g. `TlcsFile::BufferPin` vs `tinylamb::BufferPin`).
  require_owner_type_in_file: bool = False
  # If non-empty, restrict emitted symbols to these exact `qual_name`s (used to
  # track specific hooks in large headers without pulling in unrelated APIs).
  only_symbols: frozenset[str] = frozenset()
  # Skip checking individual symbols in this header (e.g. standard container
  # glue or intentionally internal-to-header helpers).
  skip_symbols: frozenset[str] = frozenset()
  # Additional internal-only namespace segment names to skip beyond
  # `detail`/`std`/`internal` (e.g. `op_traits_detail`; kept explicit so
  # public `relational_detail` is never hidden).
  skip_namespaces: frozenset[str] = frozenset()
  # Earliest `--phase N` at which this header is enforced (0 = always active,
  # including when `--phase` is omitted). Used for newly introduced Phase-N
  # headers whose in-flight consumers are still landing, avoiding temporary
  # allowlist bloat; flip back to 0 in the pre-gate wiring sync once landed.
  min_phase: int = 0


GOVERNED_HEADERS: tuple[HeaderSpec, ...] = (
    HeaderSpec(
        path="expression/stage_opt.hpp",
        owner_files=("expression/stage_opt.hpp", "expression/stage_opt.cpp"),
        # Scan all public struct/class fields (including future *Hint structs).
        field_structs=None,
        external_read_structs=frozenset({
            "ScalarInstFacts",
            "StageOptResult",
            "InRangeHint",
            "ConstSpecializeHint",
            "CaseLutHint",
            "AffineAggFactor",
            "ConditionalAggMask",
            "FusionSpan",
            "PredicateClusterPlan",
            "ScopeHoistPlan",
            "CodecPredPlan",
            "DictFunctorPlan",
            "CodecAggPlan",
            "SinkPinPlan",
            "DictJoinPlan",
            "CodecStagePlan",
        }),
        require_external_callers=True,
    ),
    HeaderSpec(
        path="expression/jit.hpp",
        owner_files=("expression/jit.hpp", "expression/jit.cpp"),
        field_structs=frozenset({"JitPackedLayout", "JitPackedInput"}),
    ),
    HeaderSpec(
        path="expression/stage_program.hpp",
        owner_files=(
            "expression/stage_program.hpp",
            "expression/stage_program.cpp",
            "expression/stage_opt.cpp",
            "expression/ir_editor.cpp",
        ),
        field_structs=frozenset({
            "StageProgram",
            "StageProgram::KernelRegion",
            "StageProgram::Domain",
            "StageProgram::Op",
            "StageProgram::Passthrough",
        }),
        external_read_structs=frozenset({
            "StageProgram::KernelRegion",
        }),
    ),
    HeaderSpec(
        path="expression/lamb_facts.hpp",
        owner_files=("expression/lamb_facts.hpp",),
        field_structs=frozenset({
            "ReprFacts",
            "EffectFlags",
            "FreqScope",
            "CheckedIntRange",
            "CheckedDoubleRange",
        }),
        check_type_names=frozenset({"ReprFacts", "EffectFlags", "FreqScope"}),
        # IntRange / DoubleRange are small value-type lattices whose helpers
        # compose inside lamb_facts.hpp; still check 0-caller across prod.
    ),
    HeaderSpec(
        path="table/pax_chunk/pax_chunk.hpp",
        owner_files=(
            "table/pax_chunk/pax_chunk.hpp",
            "table/pax_chunk/pax_chunk_access.cpp",
            "table/pax_chunk/pax_chunk_codecs.cpp",
            "table/pax_chunk/pax_chunk_encode.cpp",
            "table/pax_chunk/pax_chunk_internal.hpp",
        ),
        field_structs=frozenset({
            "PaxSubRegionSummary",
            "PaxPackedView",
            "PaxColumnSchemeHint",
        }),
        external_read_structs=frozenset({"PaxSubRegionSummary"}),
    ),
    HeaderSpec(
        path="table/tlcs_file.hpp",
        owner_files=("table/tlcs_file.hpp", "table/tlcs_file.cpp"),
        only_types=frozenset({
            "TlcsFile",
            "TlcsFile::ColumnSynopsis",
            "TlcsFile::BufferPin",
            "TlcsFile::BlockColumnSummary",
            "PendingTlcsCommit",
        }),
        field_structs=frozenset({
            "TlcsFile::ColumnSynopsis",
            "TlcsFile::BufferPin",
            "TlcsFile::BlockColumnSummary",
        }),
        external_read_structs=frozenset({
            "TlcsFile::BlockColumnSummary",
        }),
        check_type_names=frozenset({
            "TlcsFile::BufferPin",
            "TlcsFile::BlockColumnSummary",
        }),
        require_owner_type_in_file=True,
    ),
    HeaderSpec(
        path="plan/cascades.hpp",
        owner_files=(
            "plan/cascades.hpp",
            "plan/cascades.cpp",
            "plan/cascades_search.cpp",
        ),
        only_types=frozenset({
            "LogicalProperties",
            "Memo",
            "SearchEngine",
            "RuleContext",
            "PhysicalProperties",
            "GroupCardinality",
        }),
        check_free_funcs=True,
        field_structs=frozenset({
            "LogicalProperties",
            "RuleContext",
            "PhysicalProperties",
            "GroupCardinality",
        }),
    ),
    HeaderSpec(
        path="plan/join_order/dphyp.hpp",
        owner_files=("plan/join_order/dphyp.hpp",),
        field_structs=frozenset({
            "RelHyperEdge",
            "RelHyperGraph",
            "DpHypOptions",
            "RelDpHypResult",
        }),
        external_read_structs=frozenset({"RelDpHypResult"}),
        check_type_names=frozenset({
            "RelDpHypSolver",
            "DpHypSolver",
            "HyperGraph",
            "HyperEdge",
            "ConflictRule",
            "DpJoinNode",
            "DpHypResult",
        }),
        require_write_fields=frozenset({
            "DpHypOptions::cardinality_fn",
            "DpHypOptions::cost_fn",
            "DpHypOptions::deadline_fn",
        }),
        # Checked as a whole via check_type_names; avoid double-reporting
        # HyperGraph/DpHypSolver methods once flagged, though still catch them
        # if the class stays.
    ),
    HeaderSpec(
        path="plan/ir/column_id.hpp",
        owner_files=("plan/ir/column_id.hpp",),
        only_types=frozenset({
            "ColumnId",
            "TableOccId",
            "RelBitSet",
            "ColumnRegistry",
        }),
        check_free_funcs=False,
        field_structs=frozenset(),
    ),
    HeaderSpec(
        path="plan/search/order_fsm.hpp",
        owner_files=("plan/search/order_fsm.hpp",),
        only_types=frozenset({
            "BasicOrderKeySpec",
            "BasicFunctionalDep",
            "BasicOrderingEquivalenceSet",
        }),
        check_free_funcs=False,
        field_structs=frozenset({"BasicOrderKeySpec", "BasicFunctionalDep"}),
        check_aliases=True,
    ),
    HeaderSpec(
        path="table/stats/extended_stats.hpp",
        owner_files=("table/stats/extended_stats.hpp",),
        field_structs=frozenset({"FunctionalDependencyStat", "ExtendedStats"}),
        check_type_names=frozenset({"FunctionalDependencyStat", "ExtendedStats"}),
    ),
    HeaderSpec(
        path="table/stats/lp_bound.hpp",
        owner_files=("table/stats/lp_bound.hpp",),
        field_structs=frozenset({"JoinKeyNorms", "FactorJoinBin"}),
        check_type_names=frozenset({"JoinKeyNorms", "FactorJoinBin"}),
    ),
    HeaderSpec(
        path="executor/detail/cost_model.hpp",
        owner_files=("executor/detail/cost_model.hpp",),
        field_structs=frozenset({"PlanCost", "Weights"}),
    ),
    HeaderSpec(
        path="executor/detail/rpt_transfer_graph.hpp",
        owner_files=(
            "executor/detail/rpt_transfer_graph.hpp",
            "executor/detail/rpt_transfer_graph.cpp",
        ),
        field_structs=frozenset({
            "RptGraphNode",
            "RptGraphEdge",
            "RptSolvedEdge",
            "RptGraphSolveOptions",
            "RptGraphSolveResult",
        }),
        external_read_structs=frozenset({
            "RptSolvedEdge",
            "RptGraphSolveResult",
        }),
        require_write_fields=frozenset({
            "RptGraphNode::est_ndv",
            "RptGraphEdge::u_est_ndv",
            "RptGraphEdge::v_est_ndv",
        }),
    ),
    # Targeted Wave F unwired-hook tracking (re: wave_f_audit.md).
    HeaderSpec(
        path="executor/detail/pipeline/pipeline_ir.hpp",
        owner_files=(
            "executor/detail/pipeline/pipeline_ir.hpp",
            "executor/detail/pipeline/pipeline_ir.cpp",
        ),
        only_types=frozenset({"PipelineGraph"}),
        check_free_funcs=False,
        check_methods=False,
        field_structs=frozenset({"PipelineGraph"}),
        only_symbols=frozenset({"PipelineGraph::partition_chains"}),
        require_write_fields=frozenset({"PipelineGraph::partition_chains"}),
        require_owner_type_in_file=True,
    ),
    HeaderSpec(
        path="executor/detail/expression_eval.hpp",
        owner_files=(
            "executor/detail/expression_eval.hpp",
            "executor/detail/aggregate_accumulator.cpp",
        ),
        only_types=frozenset({"AggregateAccumulator"}),
        check_free_funcs=False,
        field_structs=frozenset(),
        only_symbols=frozenset({"AggregateAccumulator::MergeScaled"}),
    ),
    HeaderSpec(
        path="expression/exact_sum.hpp",
        owner_files=("expression/exact_sum.hpp", "expression/exact_sum.cpp"),
        only_types=frozenset({"ExactF64Sum"}),
        check_free_funcs=False,
        field_structs=frozenset(),
        only_symbols=frozenset({"ExactF64Sum::AddScaled"}),
    ),
    # --- Phase 1 governed headers (promoted to always-on in G1 wiring sync) ---
    HeaderSpec(
        path="expression/op_traits.hpp",
        owner_files=("expression/op_traits.hpp",),
        field_structs=frozenset({"OpTraits", "AggregateTraits"}),
        external_read_structs=frozenset({"OpTraits", "AggregateTraits"}),
        skip_namespaces=frozenset({"op_traits_detail"}),
    ),
    HeaderSpec(
        path="expression/phys_type.hpp",
        owner_files=("expression/phys_type.hpp",),
        only_types=frozenset({
            "PhysType",
            "Decimal128Bits",
            "StringSlice",
            "StringArena",
        }),
        field_structs=frozenset({"PhysType", "Decimal128Bits"}),
    ),
    HeaderSpec(
        path="expression/tile_view.hpp",
        owner_files=("expression/tile_view.hpp", "expression/tile_view.cpp"),
        field_structs=None,
    ),
    HeaderSpec(
        path="expression/ir_editor.hpp",
        owner_files=("expression/ir_editor.hpp", "expression/ir_editor.cpp"),
        field_structs=None,
    ),
    HeaderSpec(
        path="expression/tier_c0.hpp",
        owner_files=("expression/tier_c0.hpp", "expression/tier_c0.cpp"),
        field_structs=None,
    ),
    HeaderSpec(
        path="executor/detail/lowering_admission.hpp",
        owner_files=("executor/detail/lowering_admission.hpp",),
        field_structs=None,
    ),
)


VALID_EXEMPTION_KINDS = ("unmasked_preexisting", "new_header")


@dataclasses.dataclass(frozen=True)
class AllowEntry:
  """Phase-expiring allowlist entry. Must be resolved by gate G<due_phase>."""

  due_phase: int  # 0..4 (fails when --phase >= due_phase)
  action: str  # "delete" or "wire"
  reason: str


@dataclasses.dataclass(frozen=True)
class BaselineExemption:
  """Audited exemption from the prior-gate strict key-subset baseline check.

  Only two narrow, coordinator-approved categories are permitted:
    - `unmasked_preexisting`: a symbol/field that already existed at the
      baseline gate and was only masked by a lexical collision (e.g. an
      unrelated struct's identically named field was deleted, or
      `require_owner_type_in_file=True` tightened a governed header).
    - `new_header`: a minimal locked structural contract field/factory on a
      newly-governed header added at `phase` whose consumer lands in a later
      phase (`due_phase > phase`).

  Exemptions never relax `due_phase` or `--strict-stale`, and whenever any
  exemption is exercised the total allowlist count MUST remain strictly less
  than `len(baseline_allowlist)`.
  """

  phase: int  # 1..MAX_DUE_PHASE - 1
  kind: str  # "unmasked_preexisting" or "new_header"
  reason: str


@dataclasses.dataclass(frozen=True)
class DeclaredSymbol:
  header: str
  kind: str  # "func", "method", "field", "type", "alias"
  qual_name: str  # e.g. "PlanDictCodeJoin", "Memo::MergeGroups", "ScalarInstFacts::pow2_shift"
  short_name: str  # e.g. "PlanDictCodeJoin", "MergeGroups", "pow2_shift"
  owner_type: str  # "" for free func/alias, else e.g. "Memo" or "StageProgram::KernelRegion"
  is_static: bool = False
  line: int = 0


@dataclasses.dataclass(frozen=True)
class Finding:
  header: str
  symbol: str
  category: str  # "zero_caller", "write_only", "unused_field", "never_written"
  detail: str

  @property
  def key(self) -> tuple[str, str, str]:
    return (self.header, self.symbol, self.category)


# Grounded in live `opt/unified-v3` @ `9ff8573b` + `p1/1j-licm-followup` @ `5ad3de92`
# (153 entries across 23 always-on governed headers; 0 due G0, 0 due G1; down
# from 174 at `g0-base` and 191 at `7c4cde52`, while expanding governed headers
# 17 -> 23).
# Strictly monotonic-decreasing: never add entries (outside coordinator-approved
# `DEFAULT_BASELINE_EXEMPTIONS`) or bump `due_phase`.
# `due_phase` is the gate by which the item MUST be deleted or wired:
#   0 = Phase 0 (G0), 1 = Phase 1 (G1), 2 = Phase 2 (G2),
#   3 = Phase 3 (G3), 4 = Phase 4 (G4, target 0 remaining).
DEFAULT_ALLOWLIST: dict[tuple[str, str, str], AllowEntry] = {
    # --- Wave F targeted hooks ---
    ("executor/detail/pipeline/pipeline_ir.hpp", "PipelineGraph::partition_chains", "never_written"): AllowEntry(4, "wire", "4-J L12 PartitionWiseStageChain producer in pipeline_lowering"),
    ("expression/exact_sum.hpp", "ExactF64Sum::AddScaled", "zero_caller"): AllowEntry(3, "delete", "3-J/1-S use TryAddScaled (non-throwing) or delete"),
    # --- executor/detail/cost_model.hpp ---
    ("executor/detail/cost_model.hpp", "PlanCost::net_io", "unused_field"): AllowEntry(4, "wire", "4-C/5-4 distributed cost model (wire or drop by G4)"),
    ("executor/detail/cost_model.hpp", "Weights::network_byte_factor", "unused_field"): AllowEntry(4, "wire", "4-C/5-4 distributed cost model (wire or drop by G4)"),
    # --- executor/detail/rpt_transfer_graph.hpp ---
    ("executor/detail/rpt_transfer_graph.hpp", "RptGraphSolveResult::components_solved", "write_only"): AllowEntry(4, "wire", "4-C RPT+ EXPLAIN/telemetry or drop"),
    ("executor/detail/rpt_transfer_graph.hpp", "RptGraphSolveResult::root_node", "write_only"): AllowEntry(4, "wire", "4-C RPT+ EXPLAIN/telemetry or drop"),
    # --- expression/jit.hpp ---
    ("expression/jit.hpp", "JitGroupAggKernel::AggCount", "zero_caller"): AllowEntry(2, "delete", "2-J retires standalone JitGroupAggKernel"),
    ("expression/jit.hpp", "JitGroupAggKernel::RecordBytes", "zero_caller"): AllowEntry(2, "wire", "0-J2/2-J state_bytes sizing or retire with JitGroupAggKernel"),
    # --- expression/op_traits.hpp (locked 1-S G6 contract; promoted at G1) ---
    ("expression/op_traits.hpp", "AggregateTraits::count_decomposable", "write_only"): AllowEntry(2, "wire", "2-J/3-C G6 aggregate decomposability contract"),
    ("expression/op_traits.hpp", "AggregateTraits::ignores_nulls_default", "write_only"): AllowEntry(2, "wire", "2-J G6 aggregate null-handling contract"),
    ("expression/op_traits.hpp", "AggregateTraits::order_sensitive", "write_only"): AllowEntry(3, "wire", "3-C G6 order-sensitive aggregate contract"),
    ("expression/op_traits.hpp", "AggregateTraits::self_decomposable", "write_only"): AllowEntry(2, "wire", "2-J/3-C G6 aggregate decomposability contract"),
    ("expression/op_traits.hpp", "AggregateTraits::supports_partial_mode", "write_only"): AllowEntry(2, "wire", "2-J/3-C G6 PartialAggMode capability contract"),
    ("expression/op_traits.hpp", "OpTraits::injective", "write_only"): AllowEntry(3, "wire", "3-J C4 dict-functor injectivity contract"),
    ("expression/op_traits.hpp", "OpTraits::monotonicity", "write_only"): AllowEntry(3, "wire", "3-J C4 dict-functor monotonicity contract"),
    # --- expression/phys_type.hpp (locked Q10=B/U4 contract; promoted at G1) ---
    ("expression/phys_type.hpp", "PhysType::DictCode", "zero_caller"): AllowEntry(3, "wire", "3-J C1/C7 dict-code join physical type"),
    ("expression/phys_type.hpp", "PhysType::RowRef", "zero_caller"): AllowEntry(3, "wire", "3-J/4-J R9 RowRef physical type (wire or prune by G3)"),
    # --- expression/stage_opt.hpp ---
    ("expression/stage_opt.hpp", "FusionSpan::begin_node", "unused_field"): AllowEntry(2, "wire", "2-J L1/L2 maximal fusion"),
    ("expression/stage_opt.hpp", "FusionSpan::end_node", "unused_field"): AllowEntry(2, "wire", "2-J L1/L2 maximal fusion"),
    ("expression/stage_opt.hpp", "FusionSpan::node_count", "unused_field"): AllowEntry(2, "wire", "2-J L1/L2 maximal fusion"),
    ("expression/stage_opt.hpp", "AffineAggFactor::offset_c", "write_only"): AllowEntry(2, "wire", "2-J E7b affine SUM factoring"),
    ("expression/stage_opt.hpp", "AffineAggFactor::proof_strength", "write_only"): AllowEntry(2, "wire", "2-J E7b affine SUM factoring"),
    ("expression/stage_opt.hpp", "AffineAggFactor::scale_a", "write_only"): AllowEntry(2, "wire", "2-J E7b affine SUM factoring"),
    ("expression/stage_opt.hpp", "AffineAggFactor::x_input_slot", "write_only"): AllowEntry(2, "wire", "2-J E7b affine SUM factoring"),
    ("expression/stage_opt.hpp", "CodecAggPlan::allow_int_sum", "write_only"): AllowEntry(3, "wire", "3-J C5 codec aggregate pushdown"),
    ("expression/stage_opt.hpp", "CodecAggPlan::can_push_summary", "write_only"): AllowEntry(3, "wire", "3-J C5 codec aggregate pushdown"),
    ("expression/stage_opt.hpp", "CodecAggPlan::dict_two_stage_local", "write_only"): AllowEntry(3, "wire", "3-J C5 codec aggregate pushdown"),
    ("expression/stage_opt.hpp", "CodecAggPlan::weighted_const_or_rle", "write_only"): AllowEntry(3, "wire", "3-J C5 codec aggregate pushdown"),
    ("expression/stage_opt.hpp", "CodecPredPlan::empty_only", "write_only"): AllowEntry(3, "wire", "3-J C3 codec predicate pushdown"),
    ("expression/stage_opt.hpp", "CodecPredPlan::requires_exception_patches", "write_only"): AllowEntry(3, "wire", "3-J C3 codec predicate pushdown"),
    ("expression/stage_opt.hpp", "CodecStagePlan::boundary_ok", "write_only"): AllowEntry(3, "wire", "3-J C1-C7 StageProgram integration (dummy caller removed in 0-J2)"),
    ("expression/stage_opt.hpp", "CodecStagePlan::dict_functors", "write_only"): AllowEntry(3, "wire", "3-J C1-C7 StageProgram integration"),
    ("expression/stage_opt.hpp", "CodecStagePlan::hoist", "write_only"): AllowEntry(3, "wire", "3-J C2 GCM hoist"),
    ("expression/stage_opt.hpp", "CodecStagePlan::pin_plan", "write_only"): AllowEntry(3, "wire", "3-J C6 GCM late & BufferPin"),
    ("expression/stage_opt.hpp", "CodecStagePlan::pred_plans", "write_only"): AllowEntry(3, "wire", "3-J C3 codec predicate pushdown"),
    ("expression/stage_opt.hpp", "CodecStagePlan::remat_recommended", "write_only"): AllowEntry(3, "wire", "3-J C1-C7/L14 integration"),
    ("expression/stage_opt.hpp", "ConditionalAggMask::empty_is_zero", "write_only"): AllowEntry(2, "wire", "2-J K9 conditional agg mask"),
    ("expression/stage_opt.hpp", "ConditionalAggMask::has_value_expr", "write_only"): AllowEntry(2, "wire", "2-J K9 conditional agg mask"),
    ("expression/stage_opt.hpp", "ConditionalAggMask::is_count_one", "write_only"): AllowEntry(2, "wire", "2-J K9 conditional agg mask"),
    ("expression/stage_opt.hpp", "ConditionalAggMask::pred_id", "write_only"): AllowEntry(2, "wire", "2-J K9 conditional agg mask"),
    ("expression/stage_opt.hpp", "ConditionalAggMask::value_id", "write_only"): AllowEntry(2, "wire", "2-J K9 conditional agg mask (unmasked when InRangeHint deleted)"),
    ("expression/stage_opt.hpp", "ConditionalAggMask::zero_on_false", "write_only"): AllowEntry(2, "wire", "2-J K9 conditional agg mask"),
    ("expression/stage_opt.hpp", "DictFunctorPlan::invalidates_order", "write_only"): AllowEntry(3, "wire", "3-J C4 dict functor LUT"),
    ("expression/stage_opt.hpp", "DictFunctorPlan::invalidates_uniqueness", "write_only"): AllowEntry(3, "wire", "3-J C4 dict functor LUT"),
    ("expression/stage_opt.hpp", "DictFunctorPlan::monotonicity", "write_only"): AllowEntry(3, "wire", "3-J C4 dict functor LUT"),
    ("expression/stage_opt.hpp", "DictFunctorPlan::observe_err_on_referenced_only", "write_only"): AllowEntry(3, "wire", "3-J C4 dict functor LUT"),
    ("expression/stage_opt.hpp", "DictFunctorPlan::simd_shuffle_16", "write_only"): AllowEntry(3, "wire", "3-J C4 dict functor LUT"),
    ("expression/stage_opt.hpp", "DictFunctorPlan::u64_bitset_pred", "write_only"): AllowEntry(3, "wire", "3-J C4 dict functor LUT"),
    ("expression/stage_opt.hpp", "DictJoinPlan::check_partial_frozen_exceptions", "write_only"): AllowEntry(3, "wire", "3-J C7 dict-code join"),
    ("expression/stage_opt.hpp", "DictJoinPlan::many_to_one", "write_only"): AllowEntry(3, "wire", "3-J C7 dict-code join"),
    ("expression/stage_opt.hpp", "DictJoinPlan::strategy", "write_only"): AllowEntry(3, "wire", "3-J C7 dict-code join"),
    ("expression/stage_opt.hpp", "PredicateClusterPlan::cheap_simd_ids", "write_only"): AllowEntry(2, "wire", "2-J S2 predicate clustering"),
    ("expression/stage_opt.hpp", "PredicateClusterPlan::emit_empty_mask_check", "write_only"): AllowEntry(2, "wire", "2-J S2 predicate clustering"),
    ("expression/stage_opt.hpp", "PredicateClusterPlan::gated_heavy_ids", "write_only"): AllowEntry(2, "wire", "2-J S2 predicate clustering"),
    ("expression/stage_opt.hpp", "ScopeHoistPlan::observe_err_on_active_only", "write_only"): AllowEntry(3, "wire", "3-J C2 GCM hoist"),
    ("expression/stage_opt.hpp", "ScopeHoistPlan::scopes", "write_only"): AllowEntry(3, "wire", "3-J C2 GCM hoist"),
    ("expression/stage_opt.hpp", "SinkPinPlan::coalesce_gather", "write_only"): AllowEntry(3, "wire", "3-J C6 GCM late & BufferPin"),
    ("expression/stage_opt.hpp", "SinkPinPlan::late_mask_id", "write_only"): AllowEntry(3, "wire", "3-J C6 GCM late & BufferPin"),
    ("expression/stage_opt.hpp", "SinkPinPlan::owns_copy_before_spill", "write_only"): AllowEntry(3, "wire", "3-J C6 GCM late & BufferPin"),
    ("expression/stage_opt.hpp", "SinkPinPlan::requires_buffer_pin", "write_only"): AllowEntry(3, "wire", "3-J C6 GCM late & BufferPin"),
    ("expression/stage_opt.hpp", "StageOptStats::bool_canonical_marked", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::case_luts_detected", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::commuted", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::date_clamps_redundant", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::dce_eliminated", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::errors_suppressed", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::gvn_eliminated", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::narrowed_ints", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::pow2_hints", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::true_only_marked", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "StageOptStats::unchecked_guarded", "write_only"): AllowEntry(2, "wire", "2-J EXPLAIN (IR) stage_opt stats (or delete)"),
    ("expression/stage_opt.hpp", "BindTlcsCodecDesc", "zero_caller"): AllowEntry(3, "wire", "3-J C1 TLCS codec binding"),
    ("expression/stage_opt.hpp", "CanPushCodecAggregate", "zero_caller"): AllowEntry(3, "wire", "3-J C5 codec aggregate pushdown"),
    ("expression/stage_opt.hpp", "ChooseBranchStrategy", "zero_caller"): AllowEntry(2, "wire", "2-J S4 branch strategy"),
    ("expression/stage_opt.hpp", "ChooseLoadStrategy", "zero_caller"): AllowEntry(2, "wire", "2-J S5 load strategy"),
    ("expression/stage_opt.hpp", "ChooseMaskRepr", "zero_caller"): AllowEntry(2, "wire", "2-J S3 mask representation"),
    ("expression/stage_opt.hpp", "CombineConditionalAggResult", "zero_caller"): AllowEntry(2, "wire", "2-J K9 conditional agg mask"),
    ("expression/stage_opt.hpp", "FinalizeAffineSum", "zero_caller"): AllowEntry(2, "wire", "2-J E7b affine SUM factoring"),
    ("expression/stage_opt.hpp", "PlanCodecStage", "zero_caller"): AllowEntry(3, "wire", "3-J C1-C7 StageProgram integration (dummy caller removed in 0-J2)"),
    ("expression/stage_opt.hpp", "PlanConjunctOrder", "zero_caller"): AllowEntry(2, "wire", "2-J S1 conjunct ordering"),
    ("expression/stage_opt.hpp", "PlanDictCodeJoin", "zero_caller"): AllowEntry(3, "wire", "3-J C7 dict-code join"),
    ("expression/stage_opt.hpp", "PlanDictFunctorLut", "zero_caller"): AllowEntry(3, "wire", "3-J C4 dict functor LUT"),
    ("expression/stage_opt.hpp", "PlanPredicateClusters", "zero_caller"): AllowEntry(2, "wire", "2-J S2 predicate clustering"),
    ("expression/stage_opt.hpp", "PlanScopeHoist", "zero_caller"): AllowEntry(3, "wire", "3-J C2 GCM hoist"),
    ("expression/stage_opt.hpp", "PlanSinkGcmLateAndPin", "zero_caller"): AllowEntry(3, "wire", "3-J C6 GCM late & BufferPin"),
    ("expression/stage_opt.hpp", "ShouldRematAcrossCut", "zero_caller"): AllowEntry(2, "wire", "2-J L14 rematerialization across ROF cut"),
    ("expression/stage_opt.hpp", "TryExtractConditionalAggMask", "zero_caller"): AllowEntry(2, "wire", "2-J K9 conditional agg mask"),
    ("expression/stage_opt.hpp", "TryFactorAffineSum", "zero_caller"): AllowEntry(2, "wire", "2-J E7b affine SUM factoring"),
    # --- expression/tier_c0.hpp (U4d TileView entry; registered at G1) ---
    ("expression/tier_c0.hpp", "TierC0Result::error_row", "write_only"): AllowEntry(2, "wire", "P1->P2 carry-over (#369): ExecuteStageTierC0 output (wire in 2-J or delete at G2)"),
    ("expression/tier_c0.hpp", "TierC0Result::selected_count", "write_only"): AllowEntry(2, "wire", "P1->P2 carry-over (#369): ExecuteStageTierC0 output (wire in 2-J or delete at G2)"),
    ("expression/tier_c0.hpp", "TierC0Result::selected_rows", "write_only"): AllowEntry(2, "wire", "P1->P2 carry-over (#369): ExecuteStageTierC0 output (wire in 2-J or delete at G2)"),
    ("expression/tier_c0.hpp", "ExecuteStageTierC0", "zero_caller"): AllowEntry(2, "wire", "P1->P2 carry-over (#369): TileView-native StageProgram entry (wire in 2-J or delete at G2)"),
    # --- expression/tile_view.hpp (locked Q10=B metadata; promoted at G1) ---
    ("expression/tile_view.hpp", "TileRleMeta::run_id", "unused_field"): AllowEntry(3, "wire", "3-J C1/C5 RLE run-identity metadata"),
    ("expression/tile_view.hpp", "TileDictMeta::dict_id", "write_only"): AllowEntry(3, "wire", "3-J C1/C4/C7 dictionary-identity metadata"),
    # --- plan/cascades.hpp ---
    ("plan/cascades.hpp", "ExpressionRejectsNullsOnColumn", "zero_caller"): AllowEntry(3, "delete", "3-C Memo/rule cleanup (wire or delete)"),
    ("plan/cascades.hpp", "LogicalProperties::Determines", "zero_caller"): AllowEntry(3, "wire", "3-C FD-based rewrite/order DFSA or delete"),
    ("plan/cascades.hpp", "LogicalProperties::HasKey", "zero_caller"): AllowEntry(3, "wire", "3-C UniqueAggElim/Memo refresh or delete"),
    ("plan/cascades.hpp", "Memo::MergeGroups", "zero_caller"): AllowEntry(3, "wire", "3-C structural-hash Memo Union-Find"),
    ("plan/cascades.hpp", "Memo::MutableColumns", "zero_caller"): AllowEntry(3, "wire", "3-C ColumnId synthetic registration"),
    ("plan/cascades.hpp", "SearchEngine::ConsumedSteps", "zero_caller"): AllowEntry(3, "delete", "3-C task-stack Cascades (wire EXPLAIN or rename *ForTest)"),
    ("plan/cascades.hpp", "SearchEngine::OptimizeSteps", "zero_caller"): AllowEntry(3, "delete", "3-C task-stack Cascades (wire EXPLAIN or rename *ForTest)"),
    ("plan/cascades.hpp", "SearchEngine::PrunedBranches", "zero_caller"): AllowEntry(3, "delete", "3-C task-stack Cascades (wire EXPLAIN or rename *ForTest)"),
    ("plan/cascades.hpp", "SearchEngine::QueryComplexityScore", "zero_caller"): AllowEntry(3, "delete", "3-C task-stack Cascades (wire EXPLAIN or rename *ForTest)"),
    ("plan/cascades.hpp", "SearchEngine::SetOptimizeStepLimit", "zero_caller"): AllowEntry(3, "delete", "3-C task-stack Cascades (wire or rename *ForTest)"),
    # --- plan/ir/column_id.hpp ---
    ("plan/ir/column_id.hpp", "ColumnRegistry::FindTableByAlias", "zero_caller"): AllowEntry(3, "wire", "3-C ColumnId full migration"),
    ("plan/ir/column_id.hpp", "ColumnRegistry::RegisterSynthetic", "zero_caller"): AllowEntry(3, "wire", "3-C ColumnId synthetic columns"),
    ("plan/ir/column_id.hpp", "ColumnRegistry::TableCount", "zero_caller"): AllowEntry(3, "delete", "3-C ColumnId migration (wire or delete)"),
    ("plan/ir/column_id.hpp", "RelBitSet::IsInline", "zero_caller"): AllowEntry(3, "delete", "3-C rename *ForTest or delete"),
    # --- plan/search/order_fsm.hpp ---
    ("plan/search/order_fsm.hpp", "BasicOrderingEquivalenceSet::Equivalent", "zero_caller"): AllowEntry(3, "wire", "3-C order DFSA or delete"),
    ("plan/search/order_fsm.hpp", "BasicOrderingEquivalenceSet::Find", "zero_caller"): AllowEntry(3, "wire", "3-C order DFSA or delete"),
    # --- table/pax_chunk/pax_chunk.hpp ---
    ("table/pax_chunk/pax_chunk.hpp", "PaxSubRegionSummary::dbl_max", "write_only"): AllowEntry(3, "wire", "3-J C5 DOUBLE min/max summary"),
    ("table/pax_chunk/pax_chunk.hpp", "PaxSubRegionSummary::dbl_min", "write_only"): AllowEntry(3, "wire", "3-J C5 DOUBLE min/max summary"),
    ("table/pax_chunk/pax_chunk.hpp", "PaxSubRegionSummary::has_dbl_min_max", "write_only"): AllowEntry(3, "wire", "3-J C5 DOUBLE min/max summary"),
    ("table/pax_chunk/pax_chunk.hpp", "PaxSubRegionSummary::has_exact_int_sum", "write_only"): AllowEntry(3, "wire", "3-J C5 exact INT sum summary"),
    ("table/pax_chunk/pax_chunk.hpp", "BuildPaxDictCodeRemap", "zero_caller"): AllowEntry(3, "wire", "3-J C7 dict-code join remap"),
    ("table/pax_chunk/pax_chunk.hpp", "DeserializePaxNativeBlock", "zero_caller"): AllowEntry(3, "delete", "3-J PAX cleanup (wire or rename *ForTest)"),
    ("table/pax_chunk/pax_chunk.hpp", "GetPaxNativeSchemeHistogram", "zero_caller"): AllowEntry(3, "delete", "3-J PAX cleanup (wire or rename *ForTest)"),
    ("table/pax_chunk/pax_chunk.hpp", "ResetPaxNativeSchemeHistogram", "zero_caller"): AllowEntry(3, "delete", "3-J PAX cleanup (wire or rename *ForTest)"),
    # --- table/tlcs_file.hpp ---
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::all_null", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::allow_int_sum", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::dbl_max", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::dbl_min", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::dict_kind", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::encoding", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::has_dbl_min_max", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::has_int_min_max", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::has_nan", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::has_null", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::int_max", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::int_min", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::row_count", "write_only"): AllowEntry(3, "wire", "3-J C5 TLCS block summary (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "TlcsFile::BufferPin::dir_group", "write_only"): AllowEntry(3, "wire", "3-J C6 BufferPin lifetime"),
    ("table/tlcs_file.hpp", "TlcsFile::BufferPin::file", "write_only"): AllowEntry(3, "wire", "3-J C6 BufferPin lifetime (unmasked by require_owner_type_in_file)"),
    ("table/tlcs_file.hpp", "FinalizeTlcsFile", "zero_caller"): AllowEntry(3, "delete", "3-J TLCS v5 cleanup (wire or rename *ForTest)"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary", "zero_caller"): AllowEntry(3, "wire", "3-J C5 TLCS block summary"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockIntBounds", "zero_caller"): AllowEntry(3, "wire", "3-J C3/C14 TLCS block bounds"),
    ("table/tlcs_file.hpp", "TlcsFile::BufferPin", "zero_caller"): AllowEntry(3, "wire", "3-J C6 BufferPin lifetime"),
    ("table/tlcs_file.hpp", "TlcsFile::BufferPin::Chunk", "zero_caller"): AllowEntry(3, "wire", "3-J C6 BufferPin lifetime"),
    ("table/tlcs_file.hpp", "TlcsFile::BufferPin::CopyOwned", "zero_caller"): AllowEntry(3, "wire", "3-J C6 BufferPin lifetime"),
    ("table/tlcs_file.hpp", "TlcsFile::BufferPin::IsPinned", "zero_caller"): AllowEntry(3, "wire", "3-J C6 BufferPin lifetime"),
    ("table/tlcs_file.hpp", "TlcsFile::ColumnSynopses", "zero_caller"): AllowEntry(2, "wire", "2-C Stats v9 / storage stats"),
    ("table/tlcs_file.hpp", "TlcsFile::DictKinds", "zero_caller"): AllowEntry(3, "wire", "3-J C1/C7 TLCS dict binding"),
    ("table/tlcs_file.hpp", "TlcsFile::Dictionary", "zero_caller"): AllowEntry(3, "wire", "3-J C1/C7 TLCS dict binding"),
    ("table/tlcs_file.hpp", "TlcsFile::Dicts", "zero_caller"): AllowEntry(3, "wire", "3-J C1/C7 TLCS dict binding"),
    ("table/tlcs_file.hpp", "TlcsFile::DirGroupCount", "zero_caller"): AllowEntry(3, "delete", "3-J TLCS v5 cleanup (wire or rename *ForTest)"),
    ("table/tlcs_file.hpp", "TlcsFile::GetColumnAccessTelemetry", "zero_caller"): AllowEntry(3, "delete", "3-J TLCS cleanup (wire or rename *ForTest)"),
    ("table/tlcs_file.hpp", "TlcsFile::IsPagedDirectory", "zero_caller"): AllowEntry(3, "delete", "3-J TLCS cleanup (wire or rename *ForTest)"),
    ("table/tlcs_file.hpp", "TlcsFile::Path", "zero_caller"): AllowEntry(3, "delete", "3-J TLCS cleanup (wire or delete)"),
    ("table/tlcs_file.hpp", "TlcsFile::PinBlockColumn", "zero_caller"): AllowEntry(3, "wire", "3-J C6 BufferPin lifetime"),
    ("table/tlcs_file.hpp", "TlcsFile::ResetColumnAccessTelemetry", "zero_caller"): AllowEntry(3, "delete", "3-J TLCS cleanup (wire or rename *ForTest)"),
    ("table/tlcs_file.hpp", "TlcsFile::SetColumnAccessTelemetryEnabled", "zero_caller"): AllowEntry(3, "delete", "3-J TLCS cleanup (wire or rename *ForTest)"),
    ("table/tlcs_file.hpp", "TlcsFile::StreamBlockCacheLimitBytes", "zero_caller"): AllowEntry(3, "delete", "3-J TLCS cleanup (wire or rename *ForTest)"),
    ("table/tlcs_file.hpp", "TlcsFile::SummarizeBlockAllVisible", "zero_caller"): AllowEntry(3, "wire", "3-J C5 TLCS block summary"),
}

# Explicit, coordinator-approved exemptions from the prior-gate strict
# key-subset baseline check (see `BaselineExemption`). Dangling keys (removed
# from `DEFAULT_ALLOWLIST`) and keys already present in `--baseline` fail
# closed, and whenever any exemption is exercised `len(DEFAULT_ALLOWLIST)` MUST
# stay strictly less than `len(baseline_allowlist)`.
DEFAULT_BASELINE_EXEMPTIONS: dict[tuple[str, str, str], BaselineExemption] = {
    # 10 pre-existing g0-base sibling fields unmasked at G1 (coordinator #263.1).
    ("expression/stage_opt.hpp", "ConditionalAggMask::value_id", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of 5 allowlisted ConditionalAggMask fields; previously masked by deleted InRangeHint::value_id"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::all_null", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BlockColumnSummary; unmasked by require_owner_type_in_file=True"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::dict_kind", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BlockColumnSummary; unmasked by require_owner_type_in_file=True"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::has_int_min_max", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BlockColumnSummary; unmasked by require_owner_type_in_file=True"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::has_nan", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BlockColumnSummary; unmasked by require_owner_type_in_file=True"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::has_null", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BlockColumnSummary; unmasked by require_owner_type_in_file=True"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::int_max", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BlockColumnSummary; unmasked by require_owner_type_in_file=True"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::int_min", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BlockColumnSummary; unmasked by require_owner_type_in_file=True"),
    ("table/tlcs_file.hpp", "TlcsFile::BlockColumnSummary::row_count", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BlockColumnSummary; unmasked by require_owner_type_in_file=True"),
    ("table/tlcs_file.hpp", "TlcsFile::BufferPin::file", "write_only"): BaselineExemption(1, "unmasked_preexisting", "g0-base sibling of zero_caller BufferPin; unmasked by require_owner_type_in_file=True"),
    # 15 audited entries on newly-governed P1 headers (coordinator #263.2 / #369):
    # 11 locked 1-S/Q10=B/U4 contract fields/factories + 4 tier_c0 P1->P2 carry-over.
    ("expression/op_traits.hpp", "AggregateTraits::count_decomposable", "write_only"): BaselineExemption(1, "new_header", "new P1 header; locked 1-S G6 AggregateTraits contract"),
    ("expression/op_traits.hpp", "AggregateTraits::ignores_nulls_default", "write_only"): BaselineExemption(1, "new_header", "new P1 header; locked 1-S G6 AggregateTraits contract"),
    ("expression/op_traits.hpp", "AggregateTraits::order_sensitive", "write_only"): BaselineExemption(1, "new_header", "new P1 header; locked 1-S G6 AggregateTraits contract"),
    ("expression/op_traits.hpp", "AggregateTraits::self_decomposable", "write_only"): BaselineExemption(1, "new_header", "new P1 header; locked 1-S G6 AggregateTraits contract"),
    ("expression/op_traits.hpp", "AggregateTraits::supports_partial_mode", "write_only"): BaselineExemption(1, "new_header", "new P1 header; locked 1-S G6 AggregateTraits contract"),
    ("expression/op_traits.hpp", "OpTraits::injective", "write_only"): BaselineExemption(1, "new_header", "new P1 header; locked 1-S G6 OpTraits contract"),
    ("expression/op_traits.hpp", "OpTraits::monotonicity", "write_only"): BaselineExemption(1, "new_header", "new P1 header; locked 1-S G6 OpTraits contract"),
    ("expression/phys_type.hpp", "PhysType::DictCode", "zero_caller"): BaselineExemption(1, "new_header", "new P1 header; locked U4/Q10=B PhysType factory"),
    ("expression/phys_type.hpp", "PhysType::RowRef", "zero_caller"): BaselineExemption(1, "new_header", "new P1 header; locked U4/Q10=B PhysType factory"),
    ("expression/tier_c0.hpp", "TierC0Result::error_row", "write_only"): BaselineExemption(1, "new_header", "P1->P2 carry-over (#369); ExecuteStageTierC0 output (wire in 2-J or delete at G2)"),
    ("expression/tier_c0.hpp", "TierC0Result::selected_count", "write_only"): BaselineExemption(1, "new_header", "P1->P2 carry-over (#369); ExecuteStageTierC0 output (wire in 2-J or delete at G2)"),
    ("expression/tier_c0.hpp", "TierC0Result::selected_rows", "write_only"): BaselineExemption(1, "new_header", "P1->P2 carry-over (#369); ExecuteStageTierC0 output (wire in 2-J or delete at G2)"),
    ("expression/tier_c0.hpp", "ExecuteStageTierC0", "zero_caller"): BaselineExemption(1, "new_header", "P1->P2 carry-over (#369); U4d TileView entry (wire in 2-J or delete at G2)"),
    ("expression/tile_view.hpp", "TileRleMeta::run_id", "unused_field"): BaselineExemption(1, "new_header", "new P1 header; locked Q10=B TileRleMeta metadata field"),
    ("expression/tile_view.hpp", "TileDictMeta::dict_id", "write_only"): BaselineExemption(1, "new_header", "new P1 header; locked Q10=B TileDictMeta metadata field"),
}


# ---------------------------------------------------------------------------
# File discovery & include graph
# ---------------------------------------------------------------------------


def is_production_cpp(rel: Path) -> bool:
  s = rel.as_posix()
  if rel.suffix not in (".hpp", ".cpp", ".h", ".cc"):
    return False
  if any(BUILD_DIR_RE.match(part) for part in rel.parts[:-1]):
    return False
  if any(s.startswith(p) for p in IGNORED_PREFIXES):
    return False
  if NON_PROD_RE.search(s):
    return False
  return True


def is_test_cpp(rel: Path) -> bool:
  s = rel.as_posix()
  if rel.suffix not in (".hpp", ".cpp", ".h", ".cc"):
    return False
  if any(BUILD_DIR_RE.match(part) for part in rel.parts[:-1]):
    return False
  if any(s.startswith(p) for p in ("scripts/", "docs/", ".git/", "lean/", "tlaplus/")):
    return False
  return bool(TEST_FILE_RE.search(s))


def _list_repo_files(root: Path) -> list[Path]:
  """List repo files using `git ls-files` when inside a git repo, else walk."""
  if (root / ".git").exists():
    try:
      proc = subprocess.run(
          ["git", "-C", str(root), "ls-files", "--cached", "--others", "--exclude-standard"],
          capture_output=True,
          text=True,
          check=True,
      )
      out: list[Path] = []
      for line in proc.stdout.splitlines():
        if not line:
          continue
        p = root / line
        if p.is_file():
          out.append(p)
      return out
    except (OSError, subprocess.CalledProcessError):
      pass
  out = []
  for dirpath, dirnames, filenames in os.walk(root):
    rel_dir = Path(dirpath).relative_to(root)
    dirnames[:] = [
        d for d in sorted(dirnames)
        if not BUILD_DIR_RE.match(d) and d not in (".git", "scripts", "docs", "lean", "tlaplus")
    ]
    for fn in sorted(filenames):
      out.append(root / rel_dir / fn)
  return out


def discover_cpp_files(root: Path) -> tuple[list[str], list[str]]:
  """Return sorted (production_rel_paths, test_rel_paths)."""
  prod: list[str] = []
  tests: list[str] = []
  for p in _list_repo_files(root):
    rel = p.relative_to(root)
    if is_production_cpp(rel):
      prod.append(rel.as_posix())
    elif is_test_cpp(rel):
      tests.append(rel.as_posix())
  return sorted(prod), sorted(tests)


def reverse_closure_for(
    rev_edges: dict[str, set[str]], hdr: str
) -> set[str]:
  seen: set[str] = {hdr}
  stack = [hdr]
  while stack:
    cur = stack.pop()
    for user in rev_edges.get(cur, ()):
      if user not in seen:
        seen.add(user)
        stack.append(user)
  return seen


# ---------------------------------------------------------------------------
# Lightweight C++ header declaration parser
# ---------------------------------------------------------------------------

_ATTR_RE = re.compile(r"\[\[[^\]]*\]\]")
_CPP_KEYWORDS = frozenset({
    "if", "else", "for", "while", "do", "switch", "case", "return", "throw",
    "catch", "try", "sizeof", "alignof", "decltype", "static_assert",
    "static_cast", "dynamic_cast", "const_cast", "reinterpret_cast",
    "new", "delete", "operator", "namespace", "using", "typedef", "template",
    "typename", "class", "struct", "enum", "union", "friend", "public",
    "private", "protected", "virtual", "override", "final", "explicit",
    "constexpr", "consteval", "constinit", "inline", "static", "extern",
    "mutable", "volatile", "const", "noexcept", "requires", "concept",
    "co_return", "co_await", "co_yield", "alignas", "void", "bool", "char",
    "int", "long", "short", "signed", "unsigned", "float", "double", "auto",
})
_PREPROC_RE = re.compile(r"^\s*#[^\n]*", re.M)
_ACCESS_RE = re.compile(r"(public|private|protected)\s*:\s*")
_NS_RE = re.compile(r"^\s*(?:inline\s+)?namespace\s+([A-Za-z_]\w*(?:::[A-Za-z_]\w*)*)\s*\{")
_ANON_NS_RE = re.compile(r"^\s*namespace\s*\{")
_ENUM_RE = re.compile(r"^\s*enum\s+(?:class\s+|struct\s+)?([A-Za-z_]\w*)?\s*(?::\s*[^{;]+)?\{")
_UNION_RE = re.compile(r"^\s*union(?:\s+[A-Za-z_]\w*)?\s*\{")
_TYPE_DEF_RE = re.compile(
    r"^\s*(?:template\s*<[^>]*>\s*)*"
    r"(struct|class)\s+(?:alignas\s*\([^)]*\)\s+)?"
    r"([A-Za-z_]\w*)(?:\s*<[^>]*>)?(?:\s+final)?\s*(?::\s*[^{;]+)?\{"
)
_ALIAS_RE = re.compile(r"^\s*using\s+([A-Za-z_]\w*)\s*=")
_FUNC_NAME_RE = re.compile(r"([A-Za-z_]\w*)\s*\(")
_FIELD_TAIL_RE = re.compile(
    r"([A-Za-z_]\w*)\s*(?::\s*\d+\s*)?(?:\[[^\]]*\]\s*)*(?:=.*|\{.*)?$"
)


def _strip_leading_template(stmt: str) -> str:
  """Remove leading `template <...>` clauses (handling nested angle brackets)."""
  s = stmt.lstrip()
  while s.startswith("template"):
    rest = s[len("template"):].lstrip()
    if not rest.startswith("<"):
      break
    depth = 0
    i = 0
    while i < len(rest):
      ch = rest[i]
      if ch == "<":
        depth += 1
      elif ch == ">":
        depth -= 1
        if depth == 0:
          i += 1
          break
      i += 1
    s = rest[i:].lstrip()
  return s


def _find_matching_brace(text: str, open_idx: int) -> int:
  depth = 0
  n = len(text)
  i = open_idx
  while i < n:
    ch = text[i]
    if ch == "{":
      depth += 1
    elif ch == "}":
      depth -= 1
      if depth == 0:
        return i
    i += 1
  return n - 1


def _find_matching_paren(text: str, open_idx: int) -> int:
  depth = 0
  n = len(text)
  i = open_idx
  while i < n:
    ch = text[i]
    if ch == "(":
      depth += 1
    elif ch == ")":
      depth -= 1
      if depth == 0:
        return i
    i += 1
  return -1


def _strip_angle_groups(s: str) -> str:
  """Replace balanced `<...>` with `<>` so template args don't confuse parsing."""
  out: list[str] = []
  depth = 0
  for ch in s:
    if ch == "<":
      if depth == 0:
        out.append("<")
      depth += 1
    elif ch == ">":
      if depth > 0:
        depth -= 1
        if depth == 0:
          out.append(">")
      else:
        out.append(ch)
    elif depth == 0:
      out.append(ch)
  return "".join(out)


def _strip_trivial_operator_bodies(stripped: str) -> str:
  """Blank bodies of `operator==`, `operator!=`, `operator<=>`, `operator+=`, `operator+`."""
  pat = re.compile(r"\boperator\s*(?:==|!=|<=>|\+=|\+)\s*\(")
  out: list[str] = []
  pos = 0
  n = len(stripped)
  for m in pat.finditer(stripped):
    if m.start() < pos:
      continue
    p_open = stripped.find("(", m.start())
    p_close = _find_matching_paren(stripped, p_open)
    if p_close < 0:
      continue
    # Advance to `{` or `;`.
    j = p_close + 1
    while j < n and stripped[j] not in "{;":
      j += 1
    if j < n and stripped[j] == "{":
      b_close = _find_matching_brace(stripped, j)
      out.append(stripped[pos:j + 1])
      out.append("\n" * stripped[j + 1:b_close].count("\n"))
      out.append("}")
      pos = b_close + 1
  out.append(stripped[pos:])
  return "".join(out)


def parse_header_symbols(
    header_rel: str, stripped_text: str, spec: HeaderSpec
) -> tuple[list[DeclaredSymbol], list[tuple[int, int]]]:
  """Extract public symbols from a comment/string-stripped C++ header.

  Returns `(symbols, decl_name_spans)` where `decl_name_spans` are character
  offsets of declaration headers (used to exclude self-declarations when
  counting references inside the declaring header).
  """
  # Blank preprocessor lines while preserving newlines & length.
  text = _PREPROC_RE.sub(lambda m: " " * len(m.group(0)), stripped_text)
  symbols: list[DeclaredSymbol] = []
  seen: set[tuple[str, str]] = set()
  decl_spans: list[tuple[int, int]] = []

  def line_of(idx: int) -> int:
    return text.count("\n", 0, idx) + 1

  def add_sym(sym: DeclaredSymbol) -> None:
    if spec.only_symbols and sym.qual_name not in spec.only_symbols:
      return
    if sym.qual_name in spec.skip_symbols or sym.short_name in spec.skip_symbols:
      return
    k = (sym.kind, sym.qual_name)
    if k in seen:
      return
    seen.add(k)
    symbols.append(sym)

  def type_selected(qual_type: str) -> bool:
    if not spec.only_types:
      return True
    return qual_type in spec.only_types

  def type_or_descendant_selected(qual_type: str) -> bool:
    if not spec.only_types:
      return True
    if qual_type in spec.only_types:
      return True
    prefix = qual_type + "::"
    return any(t.startswith(prefix) for t in spec.only_types)

  def fields_selected(qual_type: str) -> bool:
    if spec.field_structs is None:
      return type_selected(qual_type)
    return qual_type in spec.field_structs

  def parse_block(
      start: int,
      end: int,
      ns_stack: list[str],
      type_stack: list[str],
      access: str,
  ) -> None:
    i = start
    cur_access = access
    while i < end:
      # Skip whitespace.
      while i < end and text[i].isspace():
        i += 1
      if i >= end:
        break
      if text[i] == ";":
        i += 1
        continue
      # Access specifier inside class/struct.
      if type_stack:
        am = _ACCESS_RE.match(text, i)
        if am:
          cur_access = am.group(1)
          i = am.end()
          continue

      # Scan one statement header up to top-level `;` or `{` (ignoring parens/angles/brackets).
      stmt_start = i
      paren = 0
      bracket = 0
      angle = 0
      j = i
      while j < end:
        ch = text[j]
        if ch == "(":
          paren += 1
        elif ch == ")" and paren > 0:
          paren -= 1
        elif ch == "[":
          bracket += 1
        elif ch == "]" and bracket > 0:
          bracket -= 1
        elif ch == "<" and paren == 0 and bracket == 0:
          # Avoid treating `<<`, `<=`, `<=>`, or `operator<` as template open.
          prev = text[j - 1] if j > stmt_start else " "
          nxt = text[j + 1] if j + 1 < end else " "
          if nxt not in ("<", "=") and (prev.isalnum() or prev in ("_", " ", "\t", "\n")):
            seg = text[stmt_start:j]
            if "=" not in seg and not re.search(r"\boperator\s*$", seg):
              angle += 1
        elif ch == ">" and angle > 0 and paren == 0 and bracket == 0:
          angle -= 1
        elif paren == 0 and bracket == 0 and angle == 0 and ch in (";", "{"):
          break
        j += 1

      if j >= end:
        break

      delim = text[j]
      raw_head = text[stmt_start:j]
      head = _ATTR_RE.sub(" ", raw_head).strip()
      head_no_tpl = _strip_leading_template(head)

      if delim == "{":
        b_close = _find_matching_brace(text, j)
        # Check if this is a namespace.
        if not type_stack:
          nm = _NS_RE.match(head_no_tpl + "{")
          if nm:
            parts = nm.group(1).split("::")
            # Skip `detail`, `std`, `internal`, and explicit `skip_namespaces`.
            if any(
                p in ("detail", "std", "internal") or p in spec.skip_namespaces
                for p in parts
            ):
              i = b_close + 1
              continue
            # Also skip `dsl` in cascades.hpp when only_types is set (DSL
            # helpers are pattern builders, not Memo/SearchEngine/LP).
            if spec.path == "plan/cascades.hpp" and "dsl" in parts:
              i = b_close + 1
              continue
            parse_block(j + 1, b_close, ns_stack + parts, type_stack, "public")
            i = b_close + 1
            continue
          if _ANON_NS_RE.match(head_no_tpl + "{"):
            i = b_close + 1
            continue

        # Enum definition: skip body.
        if _ENUM_RE.match(head_no_tpl + "{"):
          i = b_close + 1
          continue

        # Union definition (e.g. `union Meta { ... } meta{};`): skip body and
        # register only an optional trailing member declarator, not the tag.
        if _UNION_RE.match(head_no_tpl + "{"):
          k = b_close + 1
          while k < end and text[k] != ";":
            k += 1
          tail = text[b_close + 1:k].strip()
          if tail and cur_access == "public" and type_stack:
            qual_t = "::".join(type_stack)
            if fields_selected(qual_t):
              fm = _FIELD_TAIL_RE.match(tail)
              if fm and fm.group(1) not in _CPP_KEYWORDS:
                fname = fm.group(1)
                add_sym(DeclaredSymbol(
                    header=header_rel,
                    kind="field",
                    qual_name=f"{qual_t}::{fname}",
                    short_name=fname,
                    owner_type=qual_t,
                    line=line_of(b_close + 1),
                ))
                decl_spans.append((b_close + 1, k))
          i = k + 1
          continue

        # Struct/class definition (not a variable with brace-init like `struct Foo x{}`).
        tm = _TYPE_DEF_RE.match(head_no_tpl + "{")
        head_before_base = re.sub(
            r"\balignas\s*\([^)]*\)", "", head_no_tpl.split(":", 1)[0]
        )
        if tm and "(" not in _strip_angle_groups(head_before_base):
          kind_kw, tname = tm.group(1), tm.group(2)
          # Ignore template specializations like `struct hash<Foo>`.
          if "<" not in head_no_tpl.split("{")[0].split(":", 1)[0]:
            qual_t = "::".join(type_stack + [tname])
            if cur_access == "public":
              if qual_t in spec.check_type_names or tname in spec.check_type_names:
                add_sym(DeclaredSymbol(
                    header=header_rel,
                    kind="type",
                    qual_name=qual_t,
                    short_name=tname,
                    owner_type="::".join(type_stack),
                    line=line_of(stmt_start),
                ))
              if type_or_descendant_selected(qual_t):
                default_acc = "public" if kind_kw == "struct" else "private"
                parse_block(j + 1, b_close, ns_stack, type_stack + [tname], default_acc)
          i = b_close + 1
          continue

        # Could be a field/variable with brace-initializer `int x{0};` OR an
        # inline function/method definition `int Foo() { ... }`.
        if _looks_like_brace_init_var(head_no_tpl):
          # Advance to trailing `;`.
          k = b_close + 1
          while k < end and text[k] != ";":
            k += 1
          if cur_access == "public" and type_stack:
            qual_t = "::".join(type_stack)
            if fields_selected(qual_t):
              _maybe_add_field(head_no_tpl, qual_t, stmt_start, j)
          i = k + 1
          continue

        # Otherwise, inline function or method definition.
        if cur_access == "public":
          _maybe_add_func(head_no_tpl, type_stack, stmt_start, j)
        i = b_close + 1
        continue

      # delim == ";"
      if cur_access == "public" and head_no_tpl:
        if head_no_tpl.startswith("using "):
          if not type_stack and spec.check_aliases:
            um = _ALIAS_RE.match(head_no_tpl)
            if um:
              aname = um.group(1)
              add_sym(DeclaredSymbol(
                  header=header_rel,
                  kind="alias",
                  qual_name=aname,
                  short_name=aname,
                  owner_type="",
                  line=line_of(stmt_start),
              ))
              decl_spans.append((stmt_start, j))
        elif not head_no_tpl.startswith((
            "static_assert", "friend ", "typedef ", "extern ",
            "struct ", "class ", "enum ", "union ",
        )):
          if _looks_like_func_decl(head_no_tpl):
            _maybe_add_func(head_no_tpl, type_stack, stmt_start, j)
          elif type_stack:
            qual_t = "::".join(type_stack)
            if fields_selected(qual_t):
              _maybe_add_field(head_no_tpl, qual_t, stmt_start, j)
      i = j + 1

  def _looks_like_brace_init_var(h: str) -> bool:
    if not h:
      return False
    # If `=` precedes `{` (e.g. `int x = Foo{1}`), it's a variable (unless
    # `operator=` or default arg in parens).
    flat = _strip_angle_groups(h)
    if "(" not in flat:
      return True
    # `std::function<void(int)> fn{}` -> after _strip_angle_groups has no `(`.
    # `Foo x = Bar(1)` -> `=` appears before `(`.
    eq = flat.find("=")
    lp = flat.find("(")
    if eq != -1 and eq < lp and "operator" not in flat[:eq]:
      return True
    return False

  def _looks_like_func_decl(h: str) -> bool:
    flat = _strip_angle_groups(h)
    lp = flat.find("(")
    if lp < 0:
      return False
    eq = flat.find("=")
    if eq != -1 and eq < lp:
      # e.g. `bool x = foo();` or `static constexpr int k = bar();`
      # Exception: `operator=(...)`
      if "operator" not in flat[:eq]:
        return False
    return True

  def _maybe_add_func(
      h: str, type_stack: list[str], span_start: int, span_end: int
  ) -> None:
    if not h or h.startswith(("friend ", "static_assert", "using ", "typedef ")):
      return
    flat = _strip_angle_groups(h)
    # Strip constructor member-initializer list (after closing paren of params).
    lp = flat.find("(")
    if lp < 0:
      return
    # Skip `alignas(...)` prefix if any.
    prefix = flat[:lp].strip()
    if "operator" in prefix or "~" in prefix:
      return
    # Must have a function name right before `(`.
    m = re.search(r"([A-Za-z_]\w*)\s*$", prefix)
    if not m:
      return
    fname = m.group(1)
    if fname in _CPP_KEYWORDS:
      return
    # Skip constructors (name == enclosing type name).
    if type_stack and fname == type_stack[-1]:
      return
    # Skip deleted functions.
    rp = _find_matching_paren(flat, lp)
    if rp >= 0 and re.search(r"=\s*delete\b", flat[rp + 1:]):
      return
    # Must have a return type before `fname` (otherwise macro/ctor).
    before = prefix[:m.start()].strip()
    if not before:
      return
    # Skip `friend` anywhere in leading specifiers.
    if re.search(r"\bfriend\b", before):
      return
    is_static = bool(re.search(r"\bstatic\b", before))
    if type_stack:
      qual_t = "::".join(type_stack)
      if not spec.check_methods or not type_selected(qual_t):
        return
      if qual_t in spec.skip_method_types:
        return
      add_sym(DeclaredSymbol(
          header=header_rel,
          kind="method",
          qual_name=f"{qual_t}::{fname}",
          short_name=fname,
          owner_type=qual_t,
          is_static=is_static,
          line=line_of(span_start),
      ))
      decl_spans.append((span_start, span_end))
    else:
      if not spec.check_free_funcs:
        return
      add_sym(DeclaredSymbol(
          header=header_rel,
          kind="func",
          qual_name=fname,
          short_name=fname,
          owner_type="",
          is_static=is_static,
          line=line_of(span_start),
      ))
      decl_spans.append((span_start, span_end))

  def _maybe_add_field(
      h: str, qual_t: str, span_start: int, span_end: int
  ) -> None:
    # Skip static constants/members and `constexpr`.
    flat = _strip_angle_groups(h)
    # Strip `= ...` initializer before checking `static`/`constexpr`.
    lhs = flat.split("=", 1)[0].strip()
    if re.search(r"\b(?:static|constexpr|consteval|typedef|using|friend|operator)\b", lhs):
      return
    if "(" in lhs:
      return
    # Handle comma-separated declarators like `int a, b` cleanly.
    parts = lhs.split(",")
    for idx, part in enumerate(parts):
      p = part.strip()
      if idx == 0:
        fm = _FIELD_TAIL_RE.search(p)
        if not fm:
          continue
        before = p[:fm.start()].strip()
        if not before:
          continue
        name = fm.group(1)
      else:
        fm = re.match(r"^\s*[*&]*\s*([A-Za-z_]\w*)", p)
        if not fm:
          continue
        name = fm.group(1)
      if name in _CPP_KEYWORDS:
        continue
      add_sym(DeclaredSymbol(
          header=header_rel,
          kind="field",
          qual_name=f"{qual_t}::{name}",
          short_name=name,
          owner_type=qual_t,
          line=line_of(span_start),
      ))
      decl_spans.append((span_start, span_end))

  parse_block(0, len(text), [], [], "public")
  return symbols, decl_spans


def _blank_spans(text: str, spans: list[tuple[int, int]]) -> str:
  if not spans:
    return text
  chars = list(text)
  for s, e in spans:
    for k in range(max(0, s), min(len(chars), e)):
      if chars[k] != "\n":
        chars[k] = " "
  return "".join(chars)


# ---------------------------------------------------------------------------
# Reference / read-write classification
# ---------------------------------------------------------------------------

_MUTATING_METHOD_RE = re.compile(
    r"^\s*\.\s*(?:push_back|emplace_back|emplace|insert|insert_or_assign|"
    r"try_emplace|clear|resize|reserve|assign|swap|store|fetch_add|fetch_sub|"
    r"fetch_or|fetch_and|exchange|reset|erase|pop_back|push_front|pop_front|"
    r"shrink_to_fit|merge)\s*\("
)
_ASSIGN_AFTER_RE = re.compile(
    r"^\s*(?:=(?!=)|[+\-*/%^&|]=|<<=|>>=|\+\+|--)"
)
_PREFIX_INC_RE = re.compile(r"(?:\+\+|--)\s*[A-Za-z_]\w*(?:\s*(?:\.|->)\s*[A-Za-z_]\w*)*\s*$")
_DESIGNATED_INIT_BEFORE_RE = re.compile(r"[{,]\s*$")
_DESIGNATED_INIT_AFTER_RE = re.compile(r"^\s*(?:=(?!=)|\{)")
_SUBSCRIPT_ASSIGN_RE = re.compile(r"^\s*\[[^\]\n]*\]\s*(?:=(?!=)|[+\-*/%^&|]=|\+\+|--)")
_CALL_QUAL_DEF_TAIL_RE = re.compile(
    r"^\s*(?:const\b|noexcept(?:\s*\([^)]*\))?|volatile\b|&|&&|\s)*\{"
)


def _is_function_definition(text: str, match_start: int, name_end: int,
                            owner_short: str) -> bool:
  """Return True if occurrence of `name` at `[match_start, name_end)` is a definition."""
  n = len(text)
  j = name_end
  while j < n and text[j].isspace():
    j += 1
  if j >= n or text[j] != "(":
    return False
  rp = _find_matching_paren(text, j)
  if rp < 0:
    return False
  after = text[rp + 1:rp + 120]
  if not _CALL_QUAL_DEF_TAIL_RE.match(after):
    return False
  # Check preceding context on the same/previous line.
  before = text[max(0, match_start - 80):match_start]
  if owner_short:
    # Out-of-line method definition: `Owner::Name(...) {` (or a file-local
    # `using Alias = Owner;` typedef such as `Acc::MergeScaled(...) {`).
    if re.search(r"\b[A-Za-z_]\w*\s*(?:<[^>]*>)?\s*::\s*$", before):
      return True
    return False
  # Free function definition: not preceded by `.`, `->`, `return`, `=`, `(`, `,`, `if`, etc.
  if re.search(r"(?:\.|->|::|=|\(|,|;|\breturn|\bif|\bwhile|\bfor|\bswitch)\s*$", before):
    return False
  # Must have a return type token right before (e.g. `bool `, `> `, `* `, `& `).
  return bool(re.search(r"(?:[A-Za-z0-9_>&*])\s+$", before))


def _count_func_refs(
    text: str,
    sym: DeclaredSymbol,
    name_re: re.Pattern[str],
    *,
    is_owner_file: bool,
) -> int:
  """Count non-definition call/address-of references to a function or method."""
  if sym.short_name not in text:
    return 0
  owner_short = sym.owner_type.split("::")[-1] if sym.owner_type else ""
  count = 0
  for m in name_re.finditer(text):
    ms, me = m.start(), m.end()
    # Check it's called `name(` or `name<...>(` or referenced as `&Cls::name` / `Cls::name`.
    before_ch = text[max(0, ms - 4):ms]
    after = text[me:me + 40]
    is_call = bool(re.match(r"^\s*(?:<[^;{}()]*>\s*)?\(", after))
    is_member_access = bool(re.search(r"(?:\.|->|::)\s*$", before_ch))
    if sym.kind == "method":
      if sym.is_static:
        # Static method must be called via `Owner::Name(` (or unqualified inside owner).
        before_long = text[max(0, ms - 64):ms]
        qual_ok = bool(re.search(
            rf"\b{re.escape(owner_short)}\s*(?:<[^>]*>)?\s*::\s*$", before_long
        ))
        if not qual_ok and not is_owner_file:
          # Also allow `obj.StaticMethod(` or `using` alias of owner.
          if not re.search(r"(?:\.|->)\s*$", before_ch):
            continue
          if not is_call:
            continue
      else:
        if not is_member_access and not is_owner_file:
          continue
      if not is_call and not re.search(r"::\s*$", before_ch):
        continue
    else:
      # Free function: exclude `obj.Name(` / `obj->Name(`.
      if re.search(r"(?:\.|->)\s*$", before_ch):
        continue
      if not is_call and not re.search(r"[&(,=]\s*$", before_ch):
        continue
    if _is_function_definition(text, ms, me, owner_short):
      continue
    count += 1
  return count


def _count_field_rw(
    text: str,
    field_name: str,
    access_re: re.Pattern[str],
) -> tuple[int, int]:
  """Return `(reads, writes)` of `.field` / `->field` in `text`."""
  if field_name not in text:
    return 0, 0
  reads = 0
  writes = 0
  for m in access_re.finditer(text):
    op = m.group(1)  # "." or "->"
    op_start = m.start(1)
    end = m.end()
    after = text[end:end + 80]
    before = text[max(0, op_start - 80):op_start]

    # Designated initializer `.field = expr` or `.field{expr}`.
    if op == "." and _DESIGNATED_INIT_BEFORE_RE.search(before):
      if _DESIGNATED_INIT_AFTER_RE.match(after):
        writes += 1
        continue

    # Ignore method calls `x.field(` (a method with the same name as a field).
    if re.match(r"^\s*\(", after):
      continue

    # Direct assignment or compound assignment or postfix ++/--.
    if _ASSIGN_AFTER_RE.match(after):
      writes += 1
      continue

    # Prefix ++x.field / --x.field.
    if _PREFIX_INC_RE.search(before):
      writes += 1
      continue

    # Subscript assignment `x.field[i] = ...`.
    if _SUBSCRIPT_ASSIGN_RE.match(after):
      writes += 1
      continue

    # Mutating container/atomic method `x.field.push_back(...)`.
    if _MUTATING_METHOD_RE.match(after):
      writes += 1
      continue

    reads += 1
  return reads, writes


# ---------------------------------------------------------------------------
# Main repo scan
# ---------------------------------------------------------------------------


def scan_pipeline_datachunk(
    root: Path,
    prod_files: Iterable[str],
    stripped_by_file: dict[str, str] | None = None,
    adapter_files: frozenset[str] = DEFAULT_DATACHUNK_ADAPTER_FILES,
) -> list[str]:
  """Return violations for `DataChunk` usage in `executor/detail/pipeline/`."""
  violations: list[str] = []
  if len(adapter_files) > MAX_DATACHUNK_ADAPTER_FILES:
    violations.append(
        f"pipeline DataChunk adapter allowlist has {len(adapter_files)} files "
        f"(max {MAX_DATACHUNK_ADAPTER_FILES})"
    )
  for rel in sorted(prod_files):
    if not rel.startswith(PIPELINE_DIR) or rel in adapter_files:
      continue
    if stripped_by_file is not None and rel in stripped_by_file:
      text = stripped_by_file[rel]
    else:
      raw = (root / rel).read_text(encoding="utf-8", errors="replace")
      text = strip_comments_and_strings(raw)
    hits = len(DATACHUNK_RE.findall(text))
    if hits:
      violations.append(
          f"{rel}: {hits} forbidden DataChunk reference(s) inside {PIPELINE_DIR} "
          "(use TileView; DataChunk is restricted to the 2 boundary adapters)"
      )
  return violations


def scan_repo(
    root: Path,
    specs: Iterable[HeaderSpec] = GOVERNED_HEADERS,
    *,
    forbid_pipeline_datachunk: bool = False,
    datachunk_adapters: frozenset[str] = DEFAULT_DATACHUNK_ADAPTER_FILES,
) -> tuple[list[Finding], list[str], dict[str, int]]:
  """Scan `root` and return `(findings, datachunk_violations, stats)`."""
  prod_files, test_files = discover_cpp_files(root)
  raw_by_file: dict[str, str] = {}
  stripped_by_file: dict[str, str] = {}
  rev_edges: dict[str, set[str]] = defaultdict(set)

  for rel in prod_files:
    raw = (root / rel).read_text(encoding="utf-8", errors="replace")
    raw_by_file[rel] = raw
    for inc in INCLUDE_RE.findall(raw):
      rev_edges[inc].add(rel)

  def get_stripped(rel: str) -> str:
    s = stripped_by_file.get(rel)
    if s is None:
      s = strip_comments_and_strings(raw_by_file[rel])
      stripped_by_file[rel] = s
    return s

  # Lazy-loaded test corpus (only needed when checking `*ForTest` symbols).
  test_raw_cache: list[str] | None = None

  def has_test_ref(name: str) -> bool:
    nonlocal test_raw_cache
    if test_raw_cache is None:
      test_raw_cache = [
          (root / rel).read_text(encoding="utf-8", errors="replace")
          for rel in test_files
      ]
    pat = re.compile(rf"\b{re.escape(name)}\b")
    return any(name in txt and pat.search(txt) for txt in test_raw_cache)

  findings: list[Finding] = []
  stats: Counter[str] = Counter()
  stats["prod_files"] = len(prod_files)

  for spec in specs:
    if spec.path not in raw_by_file:
      continue
    stats["headers_scanned"] += 1
    hdr_stripped = get_stripped(spec.path)
    symbols, decl_spans = parse_header_symbols(spec.path, hdr_stripped, spec)
    stats["symbols_checked"] += len(symbols)

    # Candidate files: transitive includers of this header (plus owner_files).
    includers = reverse_closure_for(rev_edges, spec.path)
    owners = set(spec.owner_files) | {spec.path}
    candidates = sorted((includers | owners) & set(raw_by_file.keys()))

    # Header text with its own declaration headers blanked (so inline callers
    # inside function bodies still count, while declarations don't).
    hdr_no_decls = _blank_spans(hdr_stripped, decl_spans)
    hdr_no_decls_no_ops = _strip_trivial_operator_bodies(hdr_no_decls)

    for sym in symbols:
      # `*ForTest` hooks are exempt from production-caller checks as long as at
      # least one test/fuzzer file actually references them.
      if sym.short_name.endswith("ForTest") and sym.kind in ("func", "method"):
        if not has_test_ref(sym.short_name):
          findings.append(Finding(
              header=spec.path,
              symbol=sym.qual_name,
              category="zero_caller",
              detail="0 test callers (unused *ForTest hook)",
          ))
        continue

      if sym.kind in ("func", "method"):
        name_re = re.compile(rf"\b{re.escape(sym.short_name)}\b")
        total_refs = 0
        ext_refs = 0
        for rel in candidates:
          # Fast substring pre-check on raw text before stripping.
          if sym.short_name not in raw_by_file[rel]:
            continue
          txt = hdr_no_decls if rel == spec.path else get_stripped(rel)
          is_owner = rel in owners
          c = _count_func_refs(txt, sym, name_re, is_owner_file=is_owner)
          if c:
            total_refs += c
            if not is_owner:
              ext_refs += c
              break
            if not spec.require_external_callers:
              break
        if total_refs == 0:
          findings.append(Finding(
              header=spec.path,
              symbol=sym.qual_name,
              category="zero_caller",
              detail="0 production callers",
          ))
        elif spec.require_external_callers and ext_refs == 0:
          findings.append(Finding(
              header=spec.path,
              symbol=sym.qual_name,
              category="zero_caller",
              detail=f"0 external production callers ({total_refs} internal-only in owner)",
          ))

      elif sym.kind in ("type", "alias"):
        match_tok = (
            sym.qual_name
            if (spec.require_owner_type_in_file and "::" in sym.qual_name)
            else sym.short_name
        )
        name_re = re.compile(rf"\b{re.escape(match_tok)}\b")
        ext_refs = 0
        for rel in candidates:
          if rel in owners:
            continue
          if match_tok not in raw_by_file[rel]:
            continue
          txt = get_stripped(rel)
          if name_re.search(txt):
            ext_refs += 1
            break
        if ext_refs == 0:
          findings.append(Finding(
              header=spec.path,
              symbol=sym.qual_name,
              category="zero_caller",
              detail=f"0 production references outside owner ({spec.path})",
          ))

      elif sym.kind == "field":
        access_re = re.compile(rf"(\.|->)\s*{re.escape(sym.short_name)}\b")
        total_reads = 0
        total_writes = 0
        ext_reads = 0
        ext_writes = 0
        need_ext_read = sym.owner_type in spec.external_read_structs
        need_ext_write = sym.qual_name in spec.require_write_fields
        owner_short = sym.owner_type.split("::")[-1] if sym.owner_type else ""
        owner_type_re = (
            re.compile(rf"\b{re.escape(owner_short)}\b")
            if spec.require_owner_type_in_file and owner_short
            else None
        )
        for rel in candidates:
          if sym.short_name not in raw_by_file[rel]:
            continue
          if owner_type_re is not None and rel not in owners:
            if owner_short not in raw_by_file[rel]:
              continue
          if rel == spec.path:
            txt = hdr_no_decls_no_ops
          else:
            txt = get_stripped(rel)
          if owner_type_re is not None and rel not in owners:
            if not owner_type_re.search(txt):
              continue
          r, w = _count_field_rw(txt, sym.short_name, access_re)
          total_reads += r
          total_writes += w
          if rel not in owners:
            ext_reads += r
            ext_writes += w
          read_ok = ext_reads > 0 if need_ext_read else total_reads > 0
          write_ok = (not need_ext_write) or ext_writes > 0
          if read_ok and write_ok:
            break

        eff_reads = ext_reads if need_ext_read else total_reads
        if total_reads == 0 and total_writes == 0:
          findings.append(Finding(
              header=spec.path,
              symbol=sym.qual_name,
              category="unused_field",
              detail="0 production reads and 0 writes",
          ))
        elif eff_reads == 0:
          scope = "external " if need_ext_read else ""
          findings.append(Finding(
              header=spec.path,
              symbol=sym.qual_name,
              category="write_only",
              detail=(
                  f"0 {scope}production reads "
                  f"(writes={total_writes}, owner_reads={total_reads - ext_reads})"
              ),
          ))
        elif sym.qual_name in spec.require_write_fields and ext_writes == 0:
          findings.append(Finding(
              header=spec.path,
              symbol=sym.qual_name,
              category="never_written",
              detail=f"0 external production writes (reads={total_reads})",
          ))

  findings.sort(key=lambda f: (f.header, f.category, f.symbol))

  dc_violations: list[str] = []
  if forbid_pipeline_datachunk:
    dc_violations = scan_pipeline_datachunk(
        root, prod_files, stripped_by_file, datachunk_adapters
    )

  return findings, dc_violations, dict(stats)


def validate_allowlist(
    allowlist: dict[tuple[str, str, str], AllowEntry],
) -> list[str]:
  """Validate allowlist invariants (due_phase in 0..MAX_DUE_PHASE, valid action)."""
  errs: list[str] = []
  for (hdr, sym, cat), entry in sorted(allowlist.items()):
    if not (0 <= entry.due_phase <= MAX_DUE_PHASE):
      errs.append(
          f"invalid allowlist due_phase={entry.due_phase} for {hdr}:{sym} ({cat}); "
          f"must be in 0..{MAX_DUE_PHASE} (target 0 at G{MAX_DUE_PHASE})"
      )
    if entry.action not in ("delete", "wire"):
      errs.append(
          f"invalid allowlist action={entry.action!r} for {hdr}:{sym} ({cat}); "
          "must be 'delete' or 'wire'"
      )
    if not entry.reason.strip():
      errs.append(f"empty allowlist reason for {hdr}:{sym} ({cat})")
  return errs


def validate_baseline_exemptions(
    exemptions: dict[tuple[str, str, str], BaselineExemption],
    allowlist: dict[tuple[str, str, str], AllowEntry],
) -> list[str]:
  """Validate audited baseline-exemption entries and reject dangling keys."""
  errs: list[str] = []
  for key, ex in sorted(exemptions.items()):
    hdr, sym, cat = key
    if not (1 <= ex.phase < MAX_DUE_PHASE):
      errs.append(
          f"invalid baseline exemption phase={ex.phase} for {hdr}:{sym} ({cat}); "
          f"must be in 1..{MAX_DUE_PHASE - 1}"
      )
    if ex.kind not in VALID_EXEMPTION_KINDS:
      errs.append(
          f"invalid baseline exemption kind={ex.kind!r} for {hdr}:{sym} ({cat}); "
          f"must be one of {', '.join(VALID_EXEMPTION_KINDS)}"
      )
    if not ex.reason.strip():
      errs.append(f"empty baseline exemption reason for {hdr}:{sym} ({cat})")
    entry = allowlist.get(key)
    if entry is None:
      errs.append(
          f"stale baseline exemption {hdr}:{sym} ({cat}, {ex.kind}, G{ex.phase}) "
          "— no longer in DEFAULT_ALLOWLIST; remove it"
      )
    elif entry.due_phase <= ex.phase:
      errs.append(
          f"invalid baseline exemption {hdr}:{sym} ({cat}): allowlist due_phase="
          f"G{entry.due_phase} must be > exemption phase G{ex.phase}"
      )
  return errs


def check_monotonic_against_baseline(
    allowlist: dict[tuple[str, str, str], AllowEntry],
    baseline_path: Path,
    *,
    exemptions: dict[tuple[str, str, str], BaselineExemption] | None = None,
) -> list[str]:
  """Ensure `allowlist` is strictly non-growing vs a prior JSON snapshot."""
  data = json.loads(baseline_path.read_text(encoding="utf-8"))
  base_entries: dict[tuple[str, str, str], int] = {}
  for item in data.get("allowlist", []):
    key = (item["header"], item["symbol"], item["category"])
    base_entries[key] = int(item["due_phase"])
  ex_map = exemptions or {}
  errs: list[str] = []
  exercised = 0
  for key, ex in sorted(ex_map.items()):
    if key in base_entries:
      errs.append(
          f"stale baseline exemption {key[0]}:{key[1]} ({key[2]}, {ex.kind}): "
          "already present in baseline — remove it"
      )
  for key, entry in sorted(allowlist.items()):
    if key not in base_entries:
      if key in ex_map:
        exercised += 1
        continue
      errs.append(
          f"allowlist grew: new entry {key[0]}:{key[1]} ({key[2]}) not in baseline"
      )
    elif entry.due_phase > base_entries[key]:
      errs.append(
          f"allowlist relaxed: {key[0]}:{key[1]} ({key[2]}) due_phase "
          f"{base_entries[key]} -> {entry.due_phase}"
      )
  if exercised > 0 and len(allowlist) >= len(base_entries):
    errs.append(
        f"allowlist total={len(allowlist)} must be strictly < baseline "
        f"total={len(base_entries)} when {exercised} baseline exemption(s) are used"
    )
  return errs


def check_repo(
    root: Path,
    allowlist: dict[tuple[str, str, str], AllowEntry] | None = None,
    *,
    specs: Iterable[HeaderSpec] = GOVERNED_HEADERS,
    strict_stale: bool = False,
    phase: int | None = None,
    forbid_pipeline_datachunk: bool = False,
    datachunk_adapters: frozenset[str] = DEFAULT_DATACHUNK_ADAPTER_FILES,
    baseline_path: Path | None = None,
    baseline_exemptions: dict[tuple[str, str, str], BaselineExemption] | None = None,
) -> tuple[list[str], list[str], list[Finding], dict[str, int]]:
  """Run wiring checks and return `(errors, stale_notes, findings, stats)`."""
  using_default = allowlist is None
  if allowlist is None:
    allowlist = DEFAULT_ALLOWLIST
  if baseline_exemptions is None:
    baseline_exemptions = DEFAULT_BASELINE_EXEMPTIONS if using_default else {}

  errors: list[str] = validate_allowlist(allowlist)
  errors.extend(validate_baseline_exemptions(baseline_exemptions, allowlist))
  if baseline_path is not None:
    errors.extend(
        check_monotonic_against_baseline(
            allowlist, baseline_path, exemptions=baseline_exemptions
        )
    )

  spec_list = tuple(specs)
  active_specs = tuple(
      s for s in spec_list
      if s.min_phase <= 0 or (phase is not None and phase >= s.min_phase)
  )
  deferred_paths = {s.path for s in spec_list} - {s.path for s in active_specs}
  eff_forbid_dc = forbid_pipeline_datachunk or (phase is not None and phase >= 1)
  findings, dc_violations, stats = scan_repo(
      root,
      specs=active_specs,
      forbid_pipeline_datachunk=eff_forbid_dc,
      datachunk_adapters=datachunk_adapters,
  )
  stats["headers_deferred"] = len(spec_list) - len(active_specs)
  if active_specs and stats.get("headers_scanned", 0) == 0:
    errors.append(
        f"0 of {len(active_specs)} governed header(s) found under root {root} "
        "(check --root)"
    )
  else:
    for s in active_specs:
      if s.min_phase > 0 and not (root / s.path).is_file():
        errors.append(
            f"{s.path}: governed header (min_phase=G{s.min_phase}) missing "
            f"under root {root} at gate G{phase}"
        )
  errors.extend(dc_violations)

  found_keys = {f.key for f in findings}
  stale: list[str] = []

  for f in findings:
    entry = allowlist.get(f.key)
    if entry is None:
      errors.append(f"{f.header}: {f.category} {f.symbol} — {f.detail}")
    elif phase is not None and entry.due_phase <= phase:
      errors.append(
          f"{f.header}: EXPIRED (due G{entry.due_phase}, gate G{phase}, "
          f"action={entry.action}) {f.category} {f.symbol} — {f.detail}"
      )

  for key, entry in sorted(allowlist.items()):
    if key[0] in deferred_paths:
      continue
    if key not in found_keys:
      hdr, sym, cat = key
      stale.append(
          f"{hdr}: stale allowlist entry {cat} {sym} "
          f"(due G{entry.due_phase}, {entry.action}) — remove it"
      )

  if strict_stale:
    errors.extend(stale)

  return errors, stale, findings, stats


def _allowlist_to_json(
    allowlist: dict[tuple[str, str, str], AllowEntry],
) -> list[dict[str, object]]:
  return [
      {
          "header": hdr,
          "symbol": sym,
          "category": cat,
          "due_phase": e.due_phase,
          "action": e.action,
          "reason": e.reason,
      }
      for (hdr, sym, cat), e in sorted(allowlist.items())
  ]


def main(argv: list[str] | None = None) -> int:
  parser = argparse.ArgumentParser(
      description="Static 0-caller / write-only / never-written wiring gate."
  )
  parser.add_argument("--root", type=Path, default=ROOT, help="repository root")
  parser.add_argument(
      "--strict-stale",
      action="store_true",
      help="Fail if any allowlist entry is no longer triggered",
  )
  parser.add_argument(
      "--phase",
      type=int,
      default=None,
      help=(
          "Gate phase N (0..5). Fails on allowlist entries with due_phase <= N "
          "(target 0 at N=4). Also enables --forbid-pipeline-datachunk for N>=1."
      ),
  )
  parser.add_argument(
      "--forbid-pipeline-datachunk",
      action="store_true",
      help=(
          "Forbid DataChunk inside executor/detail/pipeline/ except the 2 "
          "boundary adapter files (G1+)."
      ),
  )
  parser.add_argument(
      "--datachunk-adapter",
      action="append",
      default=None,
      help=(
          "Override boundary adapter file path (repeatable, max 2). Defaults to "
          "executor/detail/pipeline/tile_view_adapter.{hpp,cpp}."
      ),
  )
  parser.add_argument(
      "--baseline",
      type=Path,
      default=None,
      help="Prior --json output to verify the allowlist did not grow or relax.",
  )
  parser.add_argument(
      "--print-allowlist",
      action="store_true",
      help="Print current findings as DEFAULT_ALLOWLIST entries and exit 0.",
  )
  parser.add_argument(
      "--json",
      type=Path,
      default=None,
      help="Write machine-readable JSON report to this path.",
  )
  args = parser.parse_args(argv)

  if args.phase is not None and args.phase < 0:
    print("wiring-lint error: --phase must be >= 0", file=sys.stderr)
    return 2

  adapters = (
      frozenset(args.datachunk_adapter)
      if args.datachunk_adapter is not None
      else DEFAULT_DATACHUNK_ADAPTER_FILES
  )

  if args.print_allowlist:
    active_specs = tuple(
        s for s in GOVERNED_HEADERS
        if s.min_phase <= 0 or (args.phase is not None and args.phase >= s.min_phase)
    )
    findings, _, stats = scan_repo(args.root, specs=active_specs)
    for f in findings:
      prev = DEFAULT_ALLOWLIST.get(f.key)
      if prev is not None:
        print(
            f"    ({f.header!r}, {f.symbol!r}, {f.category!r}): "
            f"AllowEntry({prev.due_phase}, {prev.action!r}, {prev.reason!r}),"
        )
      else:
        print(
            f"    ({f.header!r}, {f.symbol!r}, {f.category!r}): "
            f"AllowEntry(0, 'delete', {f.detail!r}),"
        )
    print(
        f"# total={len(findings)} across {stats.get('headers_scanned', 0)} "
        f"headers ({stats.get('symbols_checked', 0)} symbols)",
        file=sys.stderr,
    )
    return 0

  errors, stale, findings, stats = check_repo(
      args.root,
      strict_stale=args.strict_stale,
      phase=args.phase,
      forbid_pipeline_datachunk=args.forbid_pipeline_datachunk,
      datachunk_adapters=adapters,
      baseline_path=args.baseline,
  )

  by_cat = Counter(f.category for f in findings)
  by_due = Counter(
      DEFAULT_ALLOWLIST[f.key].due_phase
      for f in findings
      if f.key in DEFAULT_ALLOWLIST
  )

  if args.json is not None:
    report = {
        "ok": not errors,
        "phase": args.phase,
        "stats": stats,
        "counts_by_category": dict(sorted(by_cat.items())),
        "allowlisted_by_due_phase": {
            f"G{k}": v for k, v in sorted(by_due.items())
        },
        "findings": [dataclasses.asdict(f) for f in findings],
        "allowlist": _allowlist_to_json(DEFAULT_ALLOWLIST),
        "baseline_exemptions": [
            {
                "header": hdr,
                "symbol": sym,
                "category": cat,
                "phase": ex.phase,
                "kind": ex.kind,
                "reason": ex.reason,
            }
            for (hdr, sym, cat), ex in sorted(DEFAULT_BASELINE_EXEMPTIONS.items())
        ],
        "stale": stale,
        "errors": errors,
    }
    args.json.parent.mkdir(parents=True, exist_ok=True)
    args.json.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")

  if errors:
    for err in errors:
      print(f"wiring-lint violation: {err}", file=sys.stderr)
    print(
        f"wiring-lint FAILED ({len(errors)} violation(s), "
        f"{len(findings)} total finding(s) across "
        f"{stats.get('symbols_checked', 0)} symbols)",
        file=sys.stderr,
    )
    return 1

  cat_s = ", ".join(f"{k}={v}" for k, v in sorted(by_cat.items())) or "none"
  due_s = ", ".join(f"G{k}={v}" for k, v in sorted(by_due.items())) or "none"
  phase_s = f", phase=G{args.phase}" if args.phase is not None else ""
  print(
      f"wiring-lint OK ({len(findings)} allowlisted across "
      f"{stats.get('headers_scanned', 0)} headers / "
      f"{stats.get('symbols_checked', 0)} symbols{phase_s}; "
      f"by_cat: {cat_s}; due: {due_s})"
  )
  if stale:
    print(
        f"  note: {len(stale)} stale allowlist entry/entries can be removed "
        "(run with --strict-stale)"
    )
  return 0


if __name__ == "__main__":
  raise SystemExit(main())
