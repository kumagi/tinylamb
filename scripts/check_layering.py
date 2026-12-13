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
"""include-lint: enforce the declaration-layer DAG of tinylamb.

Scans every *.hpp/*.cpp under the repository root (outside build*/, scripts/
and docs/) for quoted #include directives and rejects
edges that point to a higher layer.  Layers (left = low, right = high;
a layer may only include equal or lower layers):

    common -> type -> storage(page + recovery/wal + transaction) -> index
           -> table -> database -> expression
           -> relational(executor/detail) -> plan -> executor
           -> sql(query/) -> server -> cloud -> tools

benchmark/, main.cpp and test targets (*_test*, *_fuzzer*, *_benchmark.*) sit
above everything and may include freely -- except the fuzzer harnesses listed
in PRODUCTION_FUZZERS, which CMake compiles into the production `tinylamb_sql`
static library and are therefore ordinary layer members.  page/recovery/
transaction share one rank because CMake declares them as the single
tightly-coupled Layer 3 (see CMakeLists.txt); splitting them apart is future
work.  Known, accepted violations live in DEFAULT_ALLOWLIST -- shrinking that
list is how layering regressions get paid off.

Usage:
    python3 scripts/check_layering.py                # enforce (exit 0/1)
    python3 scripts/check_layering.py --root DIR     # check another checkout
    python3 scripts/check_layering.py --allowlist f  # extend allowlist
"""

import argparse
import fnmatch
from itertools import chain
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# (layer name, path prefixes relative to repo root).  Longest prefix wins,
# so "executor/detail/" must precede "executor/".
LAYERS = (
    ("common", ("common/",)),
    ("type", ("type/",)),
    ("storage", ("page/", "recovery/", "transaction/")),
    ("index", ("index/",)),
    ("table", ("table/",)),
    ("database", ("database/",)),
    ("expression", ("expression/",)),
    ("relational", ("executor/detail/",)),
    ("plan", ("plan/",)),
    ("executor", ("executor/",)),
    ("sql", ("query/",)),
    ("server", ("server/",)),
    ("cloud", ("cloud/",)),
    ("tools", ("tools/",)),
)
RANK = {name: rank for rank, (name, _) in enumerate(LAYERS)}

TOP_PREFIXES = ("benchmark/",)  # plus main.cpp and test targets, below
TEST_PATTERN = re.compile(r"_test[\._]|_fuzzer|_benchmark\.")
# Fuzzer harnesses compiled into a production library (the `tinylamb_sql`
# sources in CMakeLists.txt), not into a test/executable target.  The generic
# TEST_PATTERN exemption must not hide their includes from the DAG.
PRODUCTION_FUZZERS = frozenset({
    "query/expr_oracle_fuzzer.cpp",
    "query/expr_oracle_fuzzer.hpp",
    "query/griffin_fuzzer.cpp",
    "query/griffin_fuzzer.hpp",
    "query/sql_aggregate_fuzzer.cpp",
    "query/sql_aggregate_fuzzer.hpp",
    "query/sql_diff_oracle_fuzzer.cpp",
    "query/sql_diff_oracle_fuzzer.hpp",
    "query/sql_join_fuzzer.cpp",
    "query/sql_join_fuzzer.hpp",
    "query/sql_ooc_fuzzer.cpp",
    "query/sql_ooc_fuzzer.hpp",
    "query/sql_oracle_fuzzer.cpp",
    "query/sql_oracle_fuzzer.hpp",
    "query/sql_plan_cache_fuzzer.cpp",
    "query/sql_plan_cache_fuzzer.hpp",
    "query/sql_session_fuzzer.cpp",
    "query/sql_session_fuzzer.hpp",
})
# These top-level trees are not production sources. Generated build*/
# directories are filtered by path component in scan_tree below.
IGNORED_PREFIXES = ("scripts/", "docs/", "lean/", "tlaplus/", ".git/")
# Match build artifact directories (build, build-*, build_*, build.*,
# cmake-build-*) without excluding source dirs like builder/ or buildtools/.
BUILD_DIR_RE = re.compile(r"^(?:cmake-)?build(?:$|[-_.])")
INCLUDE_RE = re.compile(
    r'^[ \t\f\v]*#[ \t\f\v]*include[ \t\f\v]*(?:"([^"]+)"|<([^>]+)>|([A-Za-z_]\w*))',
    re.MULTILINE,
)


def preprocess_for_includes(text: str) -> str:
    """Apply C++ phase 2 line splicing and strip comments so valid #include
    forms (#/*c*/include, #include \\\\n "...", etc.) are normalized."""
    text = re.sub(r"\\\r?\n", "", text)
    out = []
    i = 0
    n = len(text)
    while i < n:
        ch = text[i]
        nxt = text[i + 1] if i + 1 < n else ""
        if ch == "/" and nxt == "/":
            i += 2
            while i < n and text[i] != "\n":
                i += 1
        elif ch == "/" and nxt == "*":
            out.append(" ")
            i += 2
            while i + 1 < n and not (text[i] == "*" and text[i + 1] == "/"):
                if text[i] == "\n":
                    out.append("\n")
                i += 1
            i += 2
        elif ch == '"':
            out.append(ch)
            i += 1
            while i < n:
                out.append(text[i])
                if text[i] == "\\" and i + 1 < n:
                    i += 1
                    out.append(text[i])
                    i += 1
                    continue
                if text[i] == '"' or text[i] == "\n":
                    i += 1
                    break
                i += 1
        else:
            out.append(ch)
            i += 1
    return "".join(out)

# Edges the target architecture bans outright (expression→database の逆転など).  They are
# violations even where the rank order would tolerate them, and can never be
# suppressed by DEFAULT_ALLOWLIST or --allowlist.
FORBIDDEN_PATTERNS = (
    "expression/* -> database/*",
)

# Accepted violations (fnmatch patterns over "<file> -> <include>").
DEFAULT_ALLOWLIST = (
    # --- 過去レビューで既知だった違反 (V3' / V4) -------------------------
    # V1 (expression -> database) は解消済みのためエントリ削除済み。
    # V4: plan -> executor。A5 relational ファクトリ移設でほぼ解消
    # (plan/plan.hpp は不透明前方宣言、各 *_plan.cpp の EmitExecutor 実装は
    #  executor/relational_factory.cpp へ移設済み)。残存はハイブリッド
    # ハッシュのコスト推定ヘルパー (PreferHybridHashJoin / kHashJoinRowBytes
    # Estimate) が executor/hash_join_mode.hpp に在籍しているための 2 辺のみ。
    "plan/product_plan.cpp -> executor/hash_join_mode.hpp",
    "plan/implementation_rules.cpp -> executor/hash_join_mode.hpp",
    # V3': statement IR が executor 層より上位にある問題。
    #      移行期間中の直参照を許容する。
    # Expanded from wildcard 'executor/detail/* -> query/statement.hpp' (27 edges).
    # Exact edges only: a wildcard silently allows future regressions.
    "executor/detail/aggregate_accumulator.cpp -> query/statement.hpp",
    "executor/detail/build_input.cpp -> query/statement.hpp",
    "executor/detail/build_input_internal.hpp -> query/statement.hpp",
    "executor/detail/build_input_joins.cpp -> query/statement.hpp",
    "executor/detail/columnar_tlcs_fast_path.hpp -> query/statement.hpp",
    "executor/detail/explain_format.cpp -> query/statement.hpp",
    "executor/detail/explain_format.hpp -> query/statement.hpp",
    "executor/detail/expression_eval.cpp -> query/statement.hpp",
    "executor/detail/expression_eval.hpp -> query/statement.hpp",
    "executor/detail/fused_grouped_join.cpp -> query/statement.hpp",
    "executor/detail/fused_grouped_join.hpp -> query/statement.hpp",
    "executor/detail/fused_grouped_join_stream.cpp -> query/statement.hpp",
    "executor/detail/parallel_table_scan.cpp -> query/statement.hpp",
    "executor/detail/pipeline/ooc_join_cte_sources.cpp -> query/statement.hpp",
    "executor/detail/planning_heuristics.cpp -> query/statement.hpp",
    "executor/detail/planning_heuristics.hpp -> query/statement.hpp",
    "executor/detail/relational_sort_limit.cpp -> query/statement.hpp",
    "executor/detail/scan_filter.cpp -> query/statement.hpp",
    "executor/detail/subquery_runtime.cpp -> query/statement.hpp",
    "executor/detail/subquery_runtime.hpp -> query/statement.hpp",
    "executor/detail/typed_column_eval.cpp -> query/statement.hpp",
    "executor/detail/typed_stream_aggregate.cpp -> query/statement.hpp",
    "executor/detail/typed_stream_aggregate.hpp -> query/statement.hpp",
    "executor/detail/typed_stream_aggregate_internal.hpp -> query/statement.hpp",
    "executor/detail/typed_stream_aggregate_partitioned.hpp -> query/statement.hpp",
    "executor/detail/window_eval.cpp -> query/statement.hpp",
    "executor/detail/window_eval.hpp -> query/statement.hpp",
    "executor/relational.cpp -> query/statement.hpp",
    # apply / recursive_cte / unnest 物理演算子とその plan ノードは
    # SelectStatement IR を直接扱う (relational と同じ V3' 系)。
    "executor/apply.cpp -> query/statement.hpp",
    "executor/apply.hpp -> query/statement.hpp",
    "executor/recursive_cte.cpp -> query/statement.hpp",
    "executor/recursive_cte.hpp -> query/statement.hpp",
    "executor/unnest.cpp -> query/statement.hpp",
    "plan/apply_plan.cpp -> query/statement.hpp",
    "plan/apply_plan.hpp -> query/statement.hpp",
    "plan/cascades.hpp -> query/statement.hpp",
    "plan/implementation_rules.cpp -> query/statement.hpp",
    "plan/recursive_cte_plan.cpp -> query/statement.hpp",
    "plan/recursive_cte_plan.hpp -> query/statement.hpp",
    # --- 構造上既知だが未対処のエッジ (潰したらこのリストから削る) -------
    # common から type/value_type.hpp (依存ゼロの列挙型ヘッダ) を使う。
    # Expanded from wildcard 'common/* -> type/value_type.hpp' (6 edges).
    # Exact edges only: a wildcard silently allows future regressions.
    "common/decoder.cpp -> type/value_type.hpp",
    "common/decoder.hpp -> type/value_type.hpp",
    "common/encoder.cpp -> type/value_type.hpp",
    "common/encoder.hpp -> type/value_type.hpp",
    "common/runtime_filter.hpp -> type/value_type.hpp",
    "common/serdes.hpp -> type/value_type.hpp",
    # type/column.hpp が page/row_position.hpp (定数のみ) を使う。
    "type/column.hpp -> page/row_position.hpp",
    # V2 後遺症: index_scan_iterator だけ table ターゲット所属の循環回避。
    # Expanded from wildcard 'index/index_scan_iterator.cpp -> table/*' (2 edges).
    # Exact edges only: a wildcard silently allows future regressions.
    "index/index_scan_iterator.cpp -> table/iterator_base.hpp",
    "index/index_scan_iterator.cpp -> table/table.hpp",
    # Expanded from wildcard 'index/index_scan_iterator.hpp -> table/*' (2 edges).
    # Exact edges only: a wildcard silently allows future regressions.
    "index/index_scan_iterator.hpp -> table/full_scan_iterator.hpp",
    "index/index_scan_iterator.hpp -> table/iterator_base.hpp",
    # ゾーンマップ/統計が述語式を直接評価する。
    # Expanded from wildcard 'table/* -> expression/*' (7 edges).
    # Exact edges only: a wildcard silently allows future regressions.
    "table/table_statistics.cpp -> expression/binary_expression.hpp",
    "table/table_statistics.cpp -> expression/column_value.hpp",
    "table/table_statistics.cpp -> expression/constant_value.hpp",
    "table/table_statistics.cpp -> expression/expression.hpp",
    "table/table_statistics.cpp -> expression/in_expression.hpp",
    "table/table_statistics.cpp -> expression/unary_expression.hpp",
    "table/table_statistics.hpp -> expression/expression.hpp",
    # bytecode が executor/data_chunk.hpp を要求 (S6/A1 で分離候補)。
    "expression/bytecode.hpp -> executor/data_chunk.hpp",
    "expression/bytecode.cpp -> executor/data_chunk.hpp",

    # relational(executor/detail) から executor 本体への上向き。A5 で解消予定。
    # Expanded from wildcard 'executor/detail/* -> executor/*' (45 edges).
    # Exact edges only: a wildcard silently allows future regressions.
    "executor/detail/build_input_joins.cpp -> executor/query_memory.hpp",
    "executor/detail/columnar_table.hpp -> executor/query_memory.hpp",
    "executor/detail/columnar_tlcs_fast_path.cpp -> executor/query_memory.hpp",
    "executor/detail/columnar_tlcs_internal.hpp -> executor/query_memory.hpp",
    "executor/detail/explain_format.cpp -> executor/hash_join_mode.hpp",
    "executor/detail/explain_format.cpp -> executor/query_memory.hpp",
    "executor/detail/fused_grouped_join.cpp -> executor/hash_join_mode.hpp",
    "executor/detail/fused_grouped_join.cpp -> executor/query_memory.hpp",
    "executor/detail/fused_grouped_join.cpp -> executor/spill_file.hpp",
    "executor/detail/ooc/chunk_codec.hpp -> executor/data_chunk.hpp",
    "executor/detail/ooc/external_sorter.hpp -> executor/data_chunk.hpp",
    "executor/detail/ooc/recursive_partitioner.hpp -> executor/data_chunk.hpp",
    "executor/detail/ooc/spillable_store.hpp -> executor/data_chunk.hpp",
    "executor/detail/parallel_table_scan.cpp -> executor/query_memory.hpp",
    "executor/detail/pipeline/ooc_join_cte_sources.cpp -> executor/data_chunk.hpp",
    "executor/detail/pipeline/ooc_setop_incsort_sink.cpp -> executor/data_chunk.hpp",
    "executor/detail/pipeline/ooc_sinks.hpp -> executor/grouped_aggregate.hpp",
    "executor/detail/pipeline/ooc_sinks.hpp -> executor/hash_join.hpp",
    "executor/detail/pipeline/ooc_sinks.hpp -> executor/join_kind.hpp",
    "executor/detail/pipeline/ooc_window_sink.cpp -> executor/data_chunk.hpp",
    "executor/detail/pipeline/pipeline_ir.hpp -> executor/data_chunk.hpp",
    "executor/detail/pipeline/pipeline_ir.hpp -> executor/executor_base.hpp",
    "executor/detail/pipeline/pipeline_ops.hpp -> executor/distinct.hpp",
    "executor/detail/pipeline/pipeline_ops.hpp -> executor/projection.hpp",
    "executor/detail/pipeline/pipeline_ops.hpp -> executor/selection.hpp",
    "executor/detail/planning_heuristics.cpp -> executor/hash_join_mode.hpp",
    "executor/detail/planning_heuristics.cpp -> executor/query_memory.hpp",
    "executor/detail/planning_heuristics.cpp -> executor/spill_file.hpp",
    "executor/detail/relation.cpp -> executor/query_memory.hpp",
    "executor/detail/relation.cpp -> executor/spill_file.hpp",
    "executor/detail/relation.hpp -> executor/query_memory.hpp",
    "executor/detail/relation.hpp -> executor/spill_file.hpp",
    "executor/detail/relational_sort_limit.cpp -> executor/query_memory.hpp",
    "executor/detail/relational_sort_limit.cpp -> executor/spill_file.hpp",
    "executor/detail/relational_sort_limit.hpp -> executor/query_memory.hpp",
    "executor/detail/relational_sort_limit.hpp -> executor/spill_file.hpp",
    "executor/detail/subquery_runtime.cpp -> executor/aggregation.hpp",
    "executor/detail/subquery_runtime.hpp -> executor/query_memory.hpp",
    "executor/detail/typed_column_eval.cpp -> executor/aggregation.hpp",
    "executor/detail/typed_stream_aggregate.cpp -> executor/aggregation.hpp",
    "executor/detail/typed_stream_aggregate.cpp -> executor/query_memory.hpp",
    "executor/detail/typed_stream_aggregate_internal.hpp -> executor/aggregation.hpp",
    "executor/detail/typed_stream_aggregate_internal.hpp -> executor/query_memory.hpp",
    "executor/detail/typed_stream_aggregate_partitioned.cpp -> executor/query_memory.hpp",
    "executor/detail/window_eval.cpp -> executor/query_memory.hpp",
    # optimizer は query_data を使う (CMake 上 tinylamb_executor 所属)。
    # Expanded from wildcard 'plan/* -> query/query_data.hpp' (6 edges).
    # Exact edges only: a wildcard silently allows future regressions.
    "plan/cascades.cpp -> query/query_data.hpp",
    "plan/cascades_search.cpp -> query/query_data.hpp",
    "plan/implementation_rules.cpp -> query/query_data.hpp",
    "plan/implementation_rules.hpp -> query/query_data.hpp",
    "plan/optimizer.cpp -> query/query_data.hpp",
    "plan/optimizer.hpp -> query/query_data.hpp",
    # サブクエリ脱相関 (tpch Phase2-4) のため optimizer が QueryExpression
    # 内の SelectStatement を解析する。sql 局のステートメント IR を読むだけ
    # で、実行は relational/subquery_runtime 側に留まる。
    "plan/optimizer.cpp -> query/statement.hpp",
    # GroupByFinish の EXPLAIN が保持しているステートメントの GROUP BY キー数
    # を報告するだけ (statement IR の読み取りのみ)。
    "plan/group_by_plan.cpp -> query/statement.hpp",
    # Union of exact edges across tree states (no wildcard).
)


def layer_of(rel_path, *, allow_test_exemption=True):
    if allow_test_exemption and rel_path not in PRODUCTION_FUZZERS and (
            TEST_PATTERN.search(rel_path) or rel_path == "main.cpp"):
        return "top"
    if rel_path.startswith(TOP_PREFIXES):
        return "top"
    best, best_len = None, -1
    for name, prefixes in LAYERS:
        for prefix in prefixes:
            if rel_path.startswith(prefix) and len(prefix) > best_len:
                best, best_len = name, len(prefix)
    # None => outside the DAG (e.g. a root-level non-test "foo.hpp").
    # NOTE: *_test.cpp/_fuzzer.cpp files are "top", not None: the TEST_PATTERN
    # check above returns early for them (cli_main_test.cpp included).
    return best


def scan_tree(root):
    """Single walk of the tree yielding both source files and header index.

    Walking the tree twice (once for sources, once for headers) doubles the
    filesystem work on large checkouts for no benefit: both passes apply the
    same ignore rules and look at the same .hpp/.cpp files.
    """
    sources = []
    index = {}
    for path in sorted(root.rglob("*")):
        rel = path.relative_to(root).as_posix()
        if not path.is_file() or path.suffix not in (".hpp", ".cpp"):
            continue
        if (rel.startswith(IGNORED_PREFIXES) or "/.git/" in rel or
                any(BUILD_DIR_RE.match(part) for part in Path(rel).parts[:-1])):
            continue
        sources.append(rel)
        if path.suffix == ".hpp":
            index.setdefault(path.name, []).append(rel)
    return sources, index


def source_files(root):
    return scan_tree(root)[0]


def header_index(root):
    """Map basename -> list of repo-relative header paths (for bare includes)."""
    return scan_tree(root)[1]


def resolve_include(src, include, root, index):
    """Resolve a quoted include to a repo-relative path.

    Prefixed includes ("plan/plan.hpp") are already repo-relative. Bare
    includes ("plan.hpp") are resolved by preferring the including file's own
    directory, then the unique basename match. Returns None when the include
    cannot be resolved unambiguously (caller skips it, as before).
    """
    if "/" in include:
        import posixpath
        norm = posixpath.normpath(include)
        if norm.startswith("../") or norm == "..":
            src_dir = src.rpartition("/")[0]
            if src_dir:
                norm = posixpath.normpath(f"{src_dir}/{include}")
        return norm.lstrip("/")
    src_dir = src.rpartition("/")[0]
    if src_dir:
        sibling = f"{src_dir}/{include}"
        if (root / sibling).is_file():
            return sibling
    candidates = index.get(include, [])
    if len(candidates) == 1:
        return candidates[0]
    if len(candidates) > 1:
        # With src_dir == "" the old `src_dir + "/"` was "/" and matched
        # nothing, so a bare include from a root-level source could silently
        # pick candidates[0] from the wrong layer.
        def in_src_dir(c):
            return c.startswith(src_dir + "/") if src_dir else ("/" not in c)

        def shared_components(c):
            # How many leading directories the candidate shares with the
            # including file; a larger value is the closer / more plausible
            # include and avoids picking an arbitrary dictionary-first path.
            a = src_dir.split("/") if src_dir else []
            b = c.rpartition("/")[0].split("/")
            n = 0
            for x, y in zip(a, b):
                if x != y:
                    break
                n += 1
            return n

        layers = {layer_of(c) for c in candidates}
        if len(layers) == 1:
            same = [c for c in candidates if in_src_dir(c)]
            pool = same if same else candidates
            if len(pool) == 1:
                return pool[0]
            # Deterministic: closest path first, lexicographic tiebreak.
            return min(pool, key=lambda c: (-shared_components(c), c))
        same = [c for c in candidates if in_src_dir(c)]
        if len(same) == 1:
            return same[0]
        # Ambiguous bare include across multiple layers: if EVERY candidate
        # would violate the DAG from src, report deterministically instead of
        # silently skipping.
        src_layer = layer_of(src)
        if src_layer is not None and src_layer != "top":
            all_violate = True
            for c in candidates:
                dl = layer_of(c, allow_test_exemption=False)
                if dl is None or dl == "top" or not is_violation(src, src_layer, c, dl):
                    all_violate = False
                    break
            if all_violate:
                return min(candidates)
    return None


def allowed(edge, extra):
    return any(fnmatch.fnmatchcase(edge, pattern) for pattern in chain(DEFAULT_ALLOWLIST, extra))


def is_forbidden(edge):
    """Unconditionally banned edge: rank and allowlist cannot excuse it."""
    return any(fnmatch.fnmatchcase(edge, p) for p in FORBIDDEN_PATTERNS)


def is_violation(src, src_layer, include, dst_layer):
    edge = f"{src} -> {include}"
    if is_forbidden(edge):
        return True
    return RANK[dst_layer] > RANK[src_layer]


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--root", default=str(ROOT), help="repo root")
    parser.add_argument("--allowlist", action="append", default=[],
                        help="extra allowlist file ('src -> inc' lines)")
    args = parser.parse_args()

    extra = []
    for file_name in args.allowlist:
        try:
            text = Path(file_name).read_text(encoding="utf-8")
        except OSError as exc:
            parser.error(f"cannot read allowlist {file_name!r}: {exc}")
        extra += [line.strip() for line in text.splitlines()
                  if line.strip() and not line.lstrip().startswith("#")]

    violations = []
    root = Path(args.root)
    sources, index = scan_tree(root)
    for src in sources:
        src_layer = layer_of(src)
        if src_layer is None or src_layer == "top":
            continue
        raw_text = Path(args.root, src).read_text(encoding="utf-8", errors="replace")
        for quoted, angled, macro in INCLUDE_RE.findall(preprocess_for_includes(raw_text)):
            if macro:
                violations.append((src, src_layer, f"<computed-include:{macro}>", "computed"))
                continue
            include = quoted or angled
            resolved = resolve_include(src, include, root, index)
            if resolved is None:
                continue
            dst_layer = layer_of(resolved, allow_test_exemption=False)
            if dst_layer is None or dst_layer == "top":
                continue
            if not is_violation(src, src_layer, resolved, dst_layer):
                continue
            violations.append((src, src_layer, resolved, dst_layer))

    # A FORBIDDEN_PATTERNS edge is reported regardless of any allowlist entry;
    # filtering all violations through allowed() would silently excuse it.
    unallowed = [
        v for v in violations
        if is_forbidden(f"{v[0]} -> {v[2]}") or not allowed(f"{v[0]} -> {v[2]}", extra)
    ]
    for src, src_layer, include, dst_layer in sorted(unallowed):
        print(f"VIOLATION {src} [{src_layer}] -> {include} [{dst_layer}]")

    # Detect stale allowlist entries so paid-off layering debt cannot silently
    # re-authorize future regressions. Check DEFAULT_ALLOWLIST when scanning
    # the real repository (synthetic --root fixtures only contain a subset of
    # files), and always check any explicit --allowlist entries.
    edges = [f"{v[0]} -> {v[2]}" for v in violations]
    stale = []
    if root.resolve() == ROOT.resolve():
        for pattern in DEFAULT_ALLOWLIST:
            if not any(fnmatch.fnmatchcase(edge, pattern) for edge in edges):
                stale.append(pattern)
    for pattern in extra:
        if not any(fnmatch.fnmatchcase(edge, pattern) for edge in edges):
            stale.append(pattern)
    for pattern in stale:
        print(f"STALE ALLOWLIST {pattern}")

    counts = {}
    for src, src_layer, _, dst_layer in violations:
        counts[f"{src_layer}->{dst_layer}"] = counts.get(f"{src_layer}->{dst_layer}", 0) + 1
    print(f"{len(violations)} upward edge(s): "
          + ", ".join(f"{k}={v}" for k, v in sorted(counts.items()))
          + f"; allowlisted={len(violations) - len(unallowed)}")
    return 1 if (unallowed or stale) else 0


if __name__ == "__main__":
    sys.exit(main())
