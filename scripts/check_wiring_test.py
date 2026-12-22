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
"""Unit tests for scripts/check_wiring.py."""

from __future__ import annotations

import json
from pathlib import Path
import sys
import tempfile
import unittest

SCRIPT_DIR = Path(__file__).resolve().parent
if str(SCRIPT_DIR) not in sys.path:
  sys.path.insert(0, str(SCRIPT_DIR))

import check_wiring as cw  # noqa: E402


def _write(root: Path, rel: str, content: str) -> None:
  p = root / rel
  p.parent.mkdir(parents=True, exist_ok=True)
  p.write_text(content, encoding="utf-8")


class CheckWiringTest(unittest.TestCase):

  def test_detects_zero_caller_and_excludes_tests_fuzzers_benchmarks(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "mod/api.hpp",
          """
          namespace tinylamb {
          namespace detail { void InternalHelper(); }
          int LiveFree();
          int DeadFree();
          int OnlyInTests();
          int UsedForTest();
          int UnusedForTest();
          class Widget {
           public:
            void LiveMethod();
            void DeadMethod();
            static int DeadStatic();
            bool operator==(const Widget&) const { return true; }
           private:
            void PrivateUnused();
          };
          }  // namespace tinylamb
          """,
      )
      _write(
          root,
          "mod/api.cpp",
          """
          #include "mod/api.hpp"
          namespace tinylamb {
          int LiveFree() { return 1; }
          int DeadFree() { return 2; }
          int OnlyInTests() { return 3; }
          int UsedForTest() { return 4; }
          int UnusedForTest() { return 5; }
          void Widget::LiveMethod() {}
          void Widget::DeadMethod() {}
          int Widget::DeadStatic() { return 0; }
          }
          """,
      )
      _write(
          root,
          "consumer/use.cpp",
          """
          #include "mod/api.hpp"
          void Run() {
            // DeadFree();
            const char* s = "DeadMethod()";
            (void)s;
            tinylamb::Widget w;
            w.LiveMethod();
            (void)tinylamb::LiveFree();
          }
          """,
      )
      _write(
          root,
          "mod/api_test.cpp",
          '#include "mod/api.hpp"\nvoid T() { OnlyInTests(); UsedForTest(); }\n',
      )
      _write(
          root,
          "mod/api_fuzzer.cpp",
          '#include "mod/api.hpp"\nvoid F() { DeadFree(); }\n',
      )
      _write(
          root,
          "benchmark/bench.cpp",
          '#include "mod/api.hpp"\nvoid B() { Widget::DeadStatic(); }\n',
      )
      _write(
          root,
          "mod/api_benchmark_helper.cpp",
          '#include "mod/api.hpp"\nvoid BH() { DeadFree(); }\n',
      )
      spec = cw.HeaderSpec(
          path="mod/api.hpp",
          owner_files=("mod/api.hpp", "mod/api.cpp"),
      )

      findings, _, _ = cw.scan_repo(root, specs=(spec,))

      got = {(f.symbol, f.category) for f in findings}
      self.assertEqual(
          got,
          {
              ("DeadFree", "zero_caller"),
              ("OnlyInTests", "zero_caller"),
              ("UnusedForTest", "zero_caller"),
              ("Widget::DeadMethod", "zero_caller"),
              ("Widget::DeadStatic", "zero_caller"),
          },
      )

  def test_require_external_callers_catches_internal_only(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "mod/opt.hpp",
          "namespace tinylamb { int Outer(); int InnerOnly(); }\n",
      )
      _write(
          root,
          "mod/opt.cpp",
          '#include "mod/opt.hpp"\n'
          "namespace tinylamb {\n"
          "int InnerOnly() { return 1; }\n"
          "int Outer() { return InnerOnly(); }\n"
          "}\n",
      )
      _write(
          root,
          "exec/run.cpp",
          '#include "mod/opt.hpp"\nint Go() { return tinylamb::Outer(); }\n',
      )
      spec = cw.HeaderSpec(
          path="mod/opt.hpp",
          owner_files=("mod/opt.hpp", "mod/opt.cpp"),
          require_external_callers=True,
      )

      findings, _, _ = cw.scan_repo(root, specs=(spec,))

      self.assertEqual(
          [(f.symbol, f.category) for f in findings],
          [("InnerOnly", "zero_caller")],
      )

  def test_field_write_only_unused_never_written_and_operator_ignored(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "mod/facts.hpp",
          """
          namespace tinylamb {
          struct Facts {
            int read_and_written{0};
            int only_written{0};
            int owner_only_read{0};
            int untouched{0};
            int input_never_set{0};
            bool operator==(const Facts& o) const {
              return only_written == o.only_written && untouched == o.untouched;
            }
            Facts& operator+=(const Facts& rhs) {
              only_written += rhs.only_written;
              return *this;
            }
          };
          }
          """,
      )
      _write(
          root,
          "mod/facts.cpp",
          """
          #include "mod/facts.hpp"
          namespace tinylamb {
          Facts Make() {
            Facts f{.read_and_written = 1, .only_written = 2};
            f.owner_only_read = 3;
            if (f.owner_only_read > 0) ++f.only_written;
            return f;
          }
          }
          """,
      )
      _write(
          root,
          "exec/use.cpp",
          """
          #include "mod/facts.hpp"
          int Consume(const tinylamb::Facts& f) {
            return f.read_and_written + f.input_never_set;
          }
          """,
      )
      _write(
          root,
          "unrelated/other.cpp",
          "struct X { int untouched; }; int U(X x) { return x.untouched; }\n",
      )
      spec = cw.HeaderSpec(
          path="mod/facts.hpp",
          owner_files=("mod/facts.hpp", "mod/facts.cpp"),
          field_structs=frozenset({"Facts"}),
          external_read_structs=frozenset({"Facts"}),
          require_write_fields=frozenset({"Facts::input_never_set"}),
      )

      findings, _, _ = cw.scan_repo(root, specs=(spec,))

      got = {(f.symbol, f.category) for f in findings}
      self.assertEqual(
          got,
          {
              ("Facts::only_written", "write_only"),
              ("Facts::owner_only_read", "write_only"),
              ("Facts::untouched", "unused_field"),
              ("Facts::input_never_set", "never_written"),
          },
      )

  def test_phase_expiry_strict_stale_and_monotonic_baseline(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(root, "mod/a.hpp", "namespace tinylamb { void P0(); void P2(); }\n")
      spec = cw.HeaderSpec(path="mod/a.hpp", owner_files=("mod/a.hpp",))
      allow = {
          ("mod/a.hpp", "P0", "zero_caller"): cw.AllowEntry(0, "delete", "p0"),
          ("mod/a.hpp", "P2", "zero_caller"): cw.AllowEntry(2, "wire", "p2"),
          ("mod/a.hpp", "Gone", "zero_caller"): cw.AllowEntry(1, "delete", "stale"),
      }
      baseline = root / "base.json"
      baseline.write_text(
          json.dumps({
              "allowlist": [
                  {"header": "mod/a.hpp", "symbol": "P0", "category": "zero_caller", "due_phase": 0},
                  {"header": "mod/a.hpp", "symbol": "P2", "category": "zero_caller", "due_phase": 1},
              ]
          }),
          encoding="utf-8",
      )

      errs_none, stale_none, _, _ = cw.check_repo(root, allow, specs=(spec,))
      errs_stale, _, _, _ = cw.check_repo(root, allow, specs=(spec,), strict_stale=True)
      errs_p0, _, _, _ = cw.check_repo(root, allow, specs=(spec,), phase=0)
      errs_p2, _, _, _ = cw.check_repo(root, allow, specs=(spec,), phase=2)
      errs_base, _, _, _ = cw.check_repo(root, allow, specs=(spec,), baseline_path=baseline)

      self.assertEqual(errs_none, [])
      self.assertEqual(len(stale_none), 1)
      self.assertEqual(len(errs_stale), 1)
      self.assertEqual(len(errs_p0), 1)
      self.assertIn("P0", errs_p0[0])
      self.assertEqual(len(errs_p2), 2)
      self.assertTrue(any("allowlist grew" in e and "Gone" in e for e in errs_base))
      self.assertTrue(any("allowlist relaxed" in e and "P2" in e for e in errs_base))

  def test_forbid_pipeline_datachunk_and_adapter_cap(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "executor/detail/pipeline/tile_view_adapter.hpp",
          "class DataChunk; void TileViewFromDataChunk(const DataChunk&);\n",
      )
      _write(
          root,
          "executor/detail/pipeline/tile_view_adapter.cpp",
          "void MaterializeTileToDataChunk(DataChunk*) {}\n",
      )
      _write(
          root,
          "executor/detail/pipeline/op.cpp",
          "// DataChunk in comment is ok\nvoid Run(DataChunk* c) {}\n",
      )
      _write(
          root,
          "executor/detail/pipeline/op_test.cpp",
          "void T(DataChunk* c) {}\n",
      )

      errs_off, _, _, _ = cw.check_repo(root, {}, specs=())
      errs_on, _, _, _ = cw.check_repo(
          root, {}, specs=(), forbid_pipeline_datachunk=True
      )
      errs_p1, _, _, _ = cw.check_repo(root, {}, specs=(), phase=1)
      errs_cap, _, _, _ = cw.check_repo(
          root,
          {},
          specs=(),
          forbid_pipeline_datachunk=True,
          datachunk_adapters=frozenset({"a", "b", "c"}),
      )

      self.assertEqual(errs_off, [])
      self.assertEqual(len(errs_on), 1)
      self.assertIn("op.cpp: 1 forbidden DataChunk", errs_on[0])
      self.assertEqual(len(errs_p1), 1)
      self.assertTrue(any("max 2" in e for e in errs_cap))

  def test_default_allowlist_valid_and_bounded_by_g4(self):
    errs = cw.validate_allowlist(cw.DEFAULT_ALLOWLIST)

    self.assertEqual(errs, [])
    self.assertTrue(
        all(0 <= e.due_phase <= cw.MAX_DUE_PHASE for e in cw.DEFAULT_ALLOWLIST.values())
    )

  def test_type_alias_and_unqualified_owner_method(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "plan/fsm.hpp",
          """
          namespace tinylamb {
          template <class T> class Box {
           public:
            void Helper();
            void Entry();
          };
          using LiveAlias = Box<int>;
          using DeadAlias = Box<double>;
          }
          """,
      )
      _write(
          root,
          "plan/fsm.cpp",
          '#include "plan/fsm.hpp"\n'
          "namespace tinylamb {\n"
          "template <> void Box<int>::Helper() {}\n"
          "template <> void Box<int>::Entry() { Helper(); }\n"
          "}\n",
      )
      _write(
          root,
          "plan/use.cpp",
          '#include "plan/fsm.hpp"\n'
          "void U() { tinylamb::LiveAlias b; b.Entry(); }\n",
      )
      spec = cw.HeaderSpec(
          path="plan/fsm.hpp",
          owner_files=("plan/fsm.hpp", "plan/fsm.cpp"),
          check_aliases=True,
      )

      findings, _, _ = cw.scan_repo(root, specs=(spec,))

      self.assertEqual(
          [(f.symbol, f.category) for f in findings],
          [("DeadAlias", "zero_caller")],
      )

  def test_only_symbols_and_require_owner_type_in_file(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "exec/pipe.hpp",
          """
          namespace tinylamb {
          struct Graph {
            int chains{0};
            int ignored_unused{0};
          };
          class Acc {
           public:
            void MergeScaled(int w);
          };
          }
          """,
      )
      _write(
          root,
          "exec/pipe.cpp",
          '#include "exec/pipe.hpp"\n'
          "namespace tinylamb {\n"
          "using A = Acc;\n"
          "void A::MergeScaled(int) {}\n"
          "int Read(const Graph& g) { return g.chains; }\n"
          "}\n",
      )
      _write(
          root,
          "exec/other.cpp",
          '#include "exec/pipe.hpp"\n'
          "struct Stats { int chains; };\n"
          "void Bump(Stats& s) { s.chains = 1; }\n",
      )
      spec = cw.HeaderSpec(
          path="exec/pipe.hpp",
          owner_files=("exec/pipe.hpp", "exec/pipe.cpp"),
          only_types=frozenset({"Graph", "Acc"}),
          field_structs=frozenset({"Graph"}),
          only_symbols=frozenset({"Graph::chains", "Acc::MergeScaled"}),
          require_write_fields=frozenset({"Graph::chains"}),
          require_owner_type_in_file=True,
      )

      findings, _, _ = cw.scan_repo(root, specs=(spec,))

      self.assertEqual(
          {(f.symbol, f.category) for f in findings},
          {("Graph::chains", "never_written"), ("Acc::MergeScaled", "zero_caller")},
      )

  def test_alignas_struct_and_missing_root_fail_closed(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "mod/tile.hpp",
          """
          namespace tinylamb {
          struct alignas(64) TileView {
            int live{0};
            int dead{0};
            void Unused();
          };
          }
          """,
      )
      _write(
          root,
          "mod/use.cpp",
          '#include "mod/tile.hpp"\n'
          "int Read(const tinylamb::TileView& t) { return t.live; }\n",
      )
      spec = cw.HeaderSpec(
          path="mod/tile.hpp",
          owner_files=("mod/tile.hpp",),
          field_structs=None,
      )

      findings, _, _ = cw.scan_repo(root, specs=(spec,))
      bad_errs, _, _, bad_stats = cw.check_repo(
          root / "does_not_exist", {}, specs=(spec,)
      )

      self.assertEqual(
          {(f.symbol, f.category) for f in findings},
          {("TileView::dead", "unused_field"), ("TileView::Unused", "zero_caller")},
      )
      self.assertEqual(bad_stats.get("headers_scanned", 0), 0)
      self.assertTrue(any("0 of 1 governed header" in e for e in bad_errs))

  def test_skip_namespaces_nested_union_and_min_phase(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "mod/p0.hpp",
          "namespace tinylamb { int Live(); }\n",
      )
      _write(
          root,
          "mod/p1.hpp",
          """
          namespace tinylamb {
          namespace my_detail { constexpr int Helper() { return 1; } }
          namespace relational_detail { int DeadPublic(); }
          struct Col {
            union Meta {
              int a;
              double b;
            } meta{};
            union UnusedTag {
              int x;
            } dead_u{};
          };
          }
          """,
      )
      _write(
          root,
          "mod/use.cpp",
          '#include "mod/p0.hpp"\n'
          '#include "mod/p1.hpp"\n'
          "int Use(tinylamb::Col& c) { c.meta.a = 1; return tinylamb::Live() + c.meta.a; }\n",
      )
      specs = (
          cw.HeaderSpec(path="mod/p0.hpp", owner_files=("mod/p0.hpp",)),
          cw.HeaderSpec(
              path="mod/p1.hpp",
              owner_files=("mod/p1.hpp",),
              field_structs=None,
              skip_namespaces=frozenset({"my_detail"}),
              min_phase=1,
          ),
          cw.HeaderSpec(
              path="mod/missing_p1.hpp",
              owner_files=("mod/missing_p1.hpp",),
              min_phase=1,
          ),
      )

      errs_none, _, _, stats_none = cw.check_repo(root, {}, specs=specs)
      errs_p0, _, _, stats_p0 = cw.check_repo(root, {}, specs=specs, phase=0)
      errs_p1, _, findings_p1, stats_p1 = cw.check_repo(
          root, {}, specs=specs, phase=1
      )

      self.assertEqual(errs_none, [])
      self.assertEqual(stats_none["headers_deferred"], 2)
      self.assertEqual(errs_p0, [])
      self.assertEqual(stats_p0["headers_scanned"], 1)
      self.assertEqual(stats_p1["headers_scanned"], 2)
      self.assertEqual(
          {(f.symbol, f.category) for f in findings_p1},
          {("DeadPublic", "zero_caller"), ("Col::dead_u", "unused_field")},
      )
      self.assertTrue(any("mod/missing_p1.hpp" in e and "missing" in e for e in errs_p1))

  def test_baseline_exemptions_and_strict_total_shrink(self):
    self.assertEqual(
        cw.validate_baseline_exemptions(
            cw.DEFAULT_BASELINE_EXEMPTIONS, cw.DEFAULT_ALLOWLIST
        ),
        [],
    )

    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(root, "mod/a.hpp", "namespace tinylamb { void P2(); void Unmasked(); }\n")
      spec = cw.HeaderSpec(path="mod/a.hpp", owner_files=("mod/a.hpp",))
      baseline = root / "base.json"
      baseline.write_text(
          json.dumps({
              "allowlist": [
                  {"header": "mod/a.hpp", "symbol": "Old1", "category": "zero_caller", "due_phase": 1},
                  {"header": "mod/a.hpp", "symbol": "Old2", "category": "zero_caller", "due_phase": 1},
                  {"header": "mod/a.hpp", "symbol": "P2", "category": "zero_caller", "due_phase": 2},
              ]
          }),
          encoding="utf-8",
      )
      k_p2 = ("mod/a.hpp", "P2", "zero_caller")
      k_un = ("mod/a.hpp", "Unmasked", "zero_caller")
      allow_shrink = {
          k_p2: cw.AllowEntry(2, "wire", "p2"),
          k_un: cw.AllowEntry(2, "wire", "unmasked sibling"),
      }
      ex_ok = {
          k_un: cw.BaselineExemption(1, "unmasked_preexisting", "lexical collision removed"),
      }
      ex_dangling = {
          **ex_ok,
          ("mod/a.hpp", "Removed", "zero_caller"): cw.BaselineExemption(1, "new_header", "gone"),
      }
      ex_in_base = {
          **ex_ok,
          k_p2: cw.BaselineExemption(1, "unmasked_preexisting", "now in base"),
      }
      ex_bad_due = {
          k_un: cw.BaselineExemption(2, "unmasked_preexisting", "due not > phase"),
      }
      baseline_tie = root / "base_tie.json"
      baseline_tie.write_text(
          json.dumps({
              "allowlist": [
                  {"header": "mod/a.hpp", "symbol": "Old1", "category": "zero_caller", "due_phase": 1},
                  {"header": "mod/a.hpp", "symbol": "P2", "category": "zero_caller", "due_phase": 2},
              ]
          }),
          encoding="utf-8",
      )

      errs_ok, _, _, _ = cw.check_repo(
          root, allow_shrink, specs=(spec,), strict_stale=True, phase=1,
          baseline_path=baseline, baseline_exemptions=ex_ok,
      )
      errs_no_ex, _, _, _ = cw.check_repo(
          root, allow_shrink, specs=(spec,), baseline_path=baseline,
      )
      errs_tie, _, _, _ = cw.check_repo(
          root, allow_shrink, specs=(spec,), baseline_path=baseline_tie,
          baseline_exemptions=ex_ok,
      )
      errs_dang, _, _, _ = cw.check_repo(
          root, allow_shrink, specs=(spec,), baseline_exemptions=ex_dangling,
      )
      errs_base, _, _, _ = cw.check_repo(
          root, allow_shrink, specs=(spec,), baseline_path=baseline,
          baseline_exemptions=ex_in_base,
      )
      errs_due, _, _, _ = cw.check_repo(
          root, allow_shrink, specs=(spec,), baseline_exemptions=ex_bad_due,
      )

      self.assertEqual(errs_ok, [])
      self.assertTrue(any("allowlist grew" in e and "Unmasked" in e for e in errs_no_ex))
      self.assertTrue(any("strictly < baseline" in e for e in errs_tie))
      self.assertTrue(any("stale baseline exemption" in e and "Removed" in e for e in errs_dang))
      self.assertTrue(any("already present in baseline" in e and "P2" in e for e in errs_base))
      self.assertTrue(any("must be > exemption phase" in e for e in errs_due))

  def test_nested_type_requires_qualified_name_when_guarded(self):
    with tempfile.TemporaryDirectory() as td:
      root = Path(td)
      _write(
          root,
          "table/f.hpp",
          "namespace tinylamb { struct File { struct Pin {}; }; }\n",
      )
      _write(
          root,
          "expr/u.cpp",
          '#include "table/f.hpp"\nstruct Pin {}; void U(Pin) {}\n',
      )
      _write(
          root,
          "expr/q.cpp",
          '#include "table/f.hpp"\nvoid Q(tinylamb::File::Pin) {}\n',
      )
      spec = cw.HeaderSpec(
          path="table/f.hpp",
          owner_files=("table/f.hpp",),
          check_type_names=frozenset({"File::Pin"}),
          require_owner_type_in_file=True,
      )

      (root / "expr/q.cpp").unlink()
      findings_unqual, _, _ = cw.scan_repo(root, specs=(spec,))
      _write(
          root,
          "expr/q.cpp",
          '#include "table/f.hpp"\nvoid Q(tinylamb::File::Pin) {}\n',
      )
      findings_qual, _, _ = cw.scan_repo(root, specs=(spec,))

      self.assertEqual(
          [(f.symbol, f.category) for f in findings_unqual],
          [("File::Pin", "zero_caller")],
      )
      self.assertEqual(findings_qual, [])


if __name__ == "__main__":
  unittest.main()
