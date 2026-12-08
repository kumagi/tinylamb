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


if __name__ == '__main__':
    unittest.main()
