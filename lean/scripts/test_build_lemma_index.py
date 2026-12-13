#!/usr/bin/env python3
"""Unit tests for build_lemma_index.py module discovery and completeness checks."""

import json
import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import build_lemma_index as bli


class BuildLemmaIndexTest(unittest.TestCase):
    def _make_tree(self, root: Path, modules: dict[str, str]) -> None:
        for mod, body in modules.items():
            path = root / (mod.replace('.', '/') + '.lean')
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(body, encoding='utf-8')

    def test_find_minimal_roots_covers_orphan_modules(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_tree(root, {
                'TinylambOpt': 'import TinylambOpt.Base\n',
                'TinylambOpt.Base': 'def base := 1\n',
                'TinylambOpt.Orphan.Leaf': 'import TinylambOpt.Base\ndef leaf := 2\n',
                'TinylambOpt.Orphan.Top': 'import TinylambOpt.Orphan.Leaf\ndef top := 3\n',
            })

            mods = bli.collect_tinylamb_modules(root)
            roots = bli.find_minimal_roots(mods)

            self.assertEqual(
                set(mods.keys()),
                {'TinylambOpt', 'TinylambOpt.Base',
                 'TinylambOpt.Orphan.Leaf', 'TinylambOpt.Orphan.Top'},
            )
            self.assertEqual(roots, ['TinylambOpt', 'TinylambOpt.Orphan.Top'])

    def test_build_index_rejects_missing_tinylamb_modules(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_tree(root, {
                'TinylambOpt.Base': 'theorem base_thm : True := trivial\n',
                'TinylambOpt.Orphan': 'theorem orphan_thm : True := trivial\n',
            })
            idx = root / '.lake' / 'lemma_index'
            idx.mkdir(parents=True)
            raw = idx / 'raw.jsonl'
            mods_file = idx / 'modules.txt'
            db = idx / 'index.sqlite'
            raw.write_text(
                json.dumps({
                    'name': 'TinylambOpt.Base.base_thm',
                    'kind': 'theorem',
                    'isPrivate': False,
                    'module': 'TinylambOpt.Base',
                    'type': 'True',
                    'value': '',
                }) + '\n',
                encoding='utf-8',
            )
            mods_file.write_text('TinylambOpt.Base\n', encoding='utf-8')

            with self.assertRaisesRegex(RuntimeError, 'TinylambOpt.Orphan'):
                bli.build_index(lean_root=root, raw_path=raw, mods_path=mods_file, db_path=db)

            self.assertFalse(db.exists())

    def test_build_index_succeeds_when_all_modules_covered_including_empty_module(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_tree(root, {
                'TinylambOpt': 'import TinylambOpt.Base\n',
                'TinylambOpt.Base': 'theorem base_thm : True := trivial\n',
                'TinylambOpt.Orphan': 'theorem orphan_thm : True := trivial\n',
            })
            idx = root / '.lake' / 'lemma_index'
            idx.mkdir(parents=True)
            raw = idx / 'raw.jsonl'
            mods_file = idx / 'modules.txt'
            db = idx / 'index.sqlite'
            raw.write_text(
                '\n'.join([
                    json.dumps({
                        'name': 'TinylambOpt.Base.base_thm',
                        'kind': 'theorem',
                        'isPrivate': False,
                        'module': 'TinylambOpt.Base',
                        'type': 'True',
                        'value': '',
                    }),
                    json.dumps({
                        'name': 'TinylambOpt.Orphan.orphan_thm',
                        'kind': 'theorem',
                        'isPrivate': False,
                        'module': 'TinylambOpt.Orphan',
                        'type': 'True',
                        'value': '',
                    }),
                ]) + '\n',
                encoding='utf-8',
            )
            # Umbrella `TinylambOpt` has 0 decls of its own, listed in modules.txt.
            mods_file.write_text(
                'TinylambOpt\nTinylambOpt.Base\nTinylambOpt.Orphan\n',
                encoding='utf-8',
            )

            n_decls, n_mods = bli.build_index(
                lean_root=root, raw_path=raw, mods_path=mods_file, db_path=db,
            )

            self.assertEqual(n_decls, 2)
            self.assertEqual(n_mods, 3)
            self.assertTrue(db.exists())
            con = sqlite3.connect(db)
            try:
                meta = dict(con.execute('SELECT key, value FROM meta'))
                self.assertEqual(meta['n_decls'], '2')
                self.assertEqual(meta['n_modules'], '3')
                self.assertEqual(meta['expected_modules'], '3')
            finally:
                con.close()

    def test_repo_roots_cover_all_tinylamb_modules(self):
        lean_root = Path(__file__).resolve().parent.parent
        mods = bli.collect_tinylamb_modules(lean_root)
        roots = bli.find_minimal_roots(mods)

        self.assertGreater(len(mods), 0)
        self.assertGreater(len(roots), 0)
        # Every root must be a real TinylambOpt module.
        self.assertTrue(set(roots).issubset(mods.keys()))

    def test_def_body_gkey_alpha_normalizes_binders(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._make_tree(root, {
                'TinylambOpt.A': 'def f := 1\n',
                'TinylambOpt.B': 'def g := 1\n',
            })
            idx = root / '.lake' / 'lemma_index'
            idx.mkdir(parents=True)
            raw = idx / 'raw.jsonl'
            mods_file = idx / 'modules.txt'
            db = idx / 'index.sqlite'
            raw.write_text(
                '\n'.join([
                    json.dumps({
                        'name': 'TinylambOpt.A.f',
                        'kind': 'def',
                        'isPrivate': False,
                        'module': 'TinylambOpt.A',
                        'type': 'Nat → Nat → Nat',
                        'value': 'fun (sb sa : Nat) => sb + sa',
                    }),
                    json.dumps({
                        'name': 'TinylambOpt.B.g',
                        'kind': 'def',
                        'isPrivate': False,
                        'module': 'TinylambOpt.B',
                        'type': 'Nat → Nat → Nat',
                        'value': 'fun (g : Nat) (a : Nat) => g + a',
                    }),
                ]) + '\n',
                encoding='utf-8',
            )
            mods_file.write_text('TinylambOpt.A\nTinylambOpt.B\n', encoding='utf-8')

            bli.build_index(lean_root=root, raw_path=raw, mods_path=mods_file, db_path=db)

            con = sqlite3.connect(db)
            try:
                gkeys = [r[0] for r in con.execute('SELECT gkey FROM decls ORDER BY name')]
                self.assertEqual(len(gkeys), 2)
                self.assertEqual(gkeys[0], gkeys[1])
            finally:
                con.close()

    def test_lemma_canon_splits_grouped_binders(self):
        import lemma_canon as lc

        self.assertEqual(
            lc.canon('∀ (x y : Nat), x = y'),
            lc.canon('∀ (x : Nat) (y : Nat), x = y'),
        )
        self.assertEqual(
            lc.canon('∀ {x y : Nat}, x = y'),
            lc.canon('∀ {x : Nat} {y : Nat}, x = y'),
        )
        self.assertEqual(
            lc.canon('∃ (x y : Nat), x = y'),
            lc.canon('∃ (x : Nat) (y : Nat), x = y'),
        )
        self.assertEqual(
            lc.canon('fun (x y : Nat) => x + y'),
            lc.canon('fun (x : Nat) => fun (y : Nat) => x + y'),
        )
        self.assertEqual(
            lc.canon('fun\t(x y : Nat) => x + y'),
            lc.canon('fun (x : Nat) => fun (y : Nat) => x + y'),
        )
        # #40030: binder type containing inner binders must advance counter per copy.
        self.assertEqual(
            lc.canon('∀ (x y : (z : Nat) → Nat), x = y'),
            lc.canon('∀ (x : (z : Nat) → Nat) (y : (z : Nat) → Nat), x = y'),
        )
        self.assertEqual(
            lc.canon('fun (f g : ∀ (a : Nat), Nat) => f 0 + g 0'),
            lc.canon('fun (f : ∀ (a : Nat), Nat) => fun (g : ∀ (a : Nat), Nat) => f 0 + g 0'),
        )
        self.assertEqual(
            lc.canon('∃ (p q : (n : Nat) → Prop), p 0 ∧ q 0'),
            lc.canon('∃ (p : (n : Nat) → Prop) (q : (n : Nat) → Prop), p 0 ∧ q 0'),
        )

    def test_lemma_search_parse_query_implicit_and_multiline_binders(self):
        import lemma_canon as lc
        import lemma_search as ls

        hint, sig = ls.parse_query('theorem foo {n : Nat} (h : n > 0) : n ≠ 0')
        self.assertEqual(hint, 'foo')
        self.assertEqual(lc.canon(sig), lc.canon('∀ {n : Nat} (h : n > 0), n ≠ 0'))

        hint2, sig2 = ls.parse_query('lemma bar [DecidableEq α]\n  (x y : α)\n  : x = y → y = x')
        self.assertEqual(hint2, 'bar')
        self.assertEqual(
            lc.canon(sig2),
            lc.canon('∀ [DecidableEq α] (x : α) (y : α), x = y → y = x'),
        )

    def test_check_unimported_proofs_ignores_commented_imports(self):
        import check_unimported_proofs as cup

        with tempfile.TemporaryDirectory() as tmp:
            p = Path(tmp) / 'Sample.lean'
            p.write_text(
                'import TinylambOpt.Real\n'
                '-- import TinylambOpt.LineCommented\n'
                '/- doc comment\n'
                'import TinylambOpt.BlockCommented\n'
                '/- nested\n'
                'import TinylambOpt.NestedCommented\n'
                '-/\n'
                'import defines its own thing\n'
                '-/\n'
                'def s := "\nimport TinylambOpt.InString\n"\n',
                encoding='utf-8',
            )
            self.assertEqual(cup.get_imports(p, {}), ['TinylambOpt.Real'])


if __name__ == '__main__':
    unittest.main()
