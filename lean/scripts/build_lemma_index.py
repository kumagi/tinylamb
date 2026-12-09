#!/usr/bin/env python3
"""Build .lake/lemma_index/index.sqlite from .lake/lemma_index/raw.jsonl.

Run via scripts/rebuild_lemma_index.sh (or directly after DumpLemmaIndex.lean).
"""
import argparse, json, os, re, sqlite3, sys, tempfile, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lemma_canon import canon, sig_tokens

LEAN = Path(__file__).resolve().parent.parent
IDX = LEAN / '.lake' / 'lemma_index'
RAW = IDX / 'raw.jsonl'
MODS = IDX / 'modules.txt'
DB = IDX / 'index.sqlite'

IMPORT_RE = re.compile(r'^\s*import\s+([A-Za-z0-9_.]+)', re.MULTILINE)

GENERATED_RE = re.compile(
    r'(_proof_\d|\.ax_\d|_native\.|\.eq_\d|_unary\.|\.match_\d|_cstage|_mutual\.|'
    r'_closed_|_lam_|\.splitter|_proof\b|_simp_\d|brecOn|_unary|\.casesOn\.|\.rec\.|'
    r'ctor_|\.ctor_|_mk\.|induct$|_induct\.|\.below$|\.elim!|_unary)')


def collect_tinylamb_modules(lean_root: Path) -> dict[str, Path]:
    """Discover every TinylambOpt and TinylambOpt.* module under lean_root."""
    mod_to_path: dict[str, Path] = {}
    pkg_dir = lean_root / 'TinylambOpt'
    if pkg_dir.is_dir():
        for dirpath, dirs, filenames in os.walk(pkg_dir):
            dirs[:] = [d for d in dirs if d != '.lake' and not d.startswith('.')]
            for fn in filenames:
                if fn.endswith('.lean'):
                    full = Path(dirpath) / fn
                    rel = full.relative_to(lean_root).with_suffix('')
                    mod_to_path['.'.join(rel.parts)] = full
    umbrella = lean_root / 'TinylambOpt.lean'
    if umbrella.is_file():
        mod_to_path['TinylambOpt'] = umbrella
    return mod_to_path


def find_minimal_roots(mod_to_path: dict[str, Path]) -> list[str]:
    """Return a minimal root set whose transitive import closure covers mod_to_path."""
    modules = set(mod_to_path.keys())
    imports_of: dict[str, list[str]] = {}
    imported_by: dict[str, set[str]] = {m: set() for m in modules}
    for m, path in mod_to_path.items():
        text = path.read_text(encoding='utf-8', errors='replace')
        deps = [dep for dep in IMPORT_RE.findall(text) if dep in modules]
        imports_of[m] = deps
        for dep in deps:
            imported_by[dep].add(m)

    roots = sorted(m for m in modules if not imported_by[m])

    # Verify transitive closure covers every module (handles any hypothetical cycle).
    covered: set[str] = set()
    stack = list(roots)
    while stack:
        cur = stack.pop()
        if cur in covered:
            continue
        covered.add(cur)
        for dep in imports_of.get(cur, ()):
            if dep not in covered:
                stack.append(dep)
    for m in sorted(modules - covered):
        if m in covered:
            continue
        roots.append(m)
        stack = [m]
        while stack:
            cur = stack.pop()
            if cur in covered:
                continue
            covered.add(cur)
            for dep in imports_of.get(cur, ()):
                if dep not in covered:
                    stack.append(dep)
    return sorted(roots)


def demangle(name, module):
    """`_private.<mod>.<idx>.<orig>` -> <orig>."""
    pref = f'_private.{module}.'
    if name.startswith(pref):
        rest = name[len(pref):]
        if '.' in rest:
            return rest.split('.', 1)[1]
    return name


def build_index(
    lean_root: Path = LEAN,
    raw_path: Path = RAW,
    mods_path: Path = MODS,
    db_path: Path = DB,
) -> tuple[int, int]:
    if not raw_path.exists():
        raise FileNotFoundError(f'error: {raw_path} not found; run DumpLemmaIndex.lean first')
    t0 = time.time()
    db_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix='.index.sqlite.', suffix='.tmp', dir=db_path.parent)
    os.close(fd)
    tmp_db = Path(tmp_name)
    con = None
    try:
        con = sqlite3.connect(tmp_db)
        cur = con.cursor()
        cur.executescript('''
        CREATE TABLE meta(key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE decls(
          id INTEGER PRIMARY KEY,
          name TEXT NOT NULL,
          kind TEXT NOT NULL,
          private INTEGER NOT NULL,
          module TEXT NOT NULL,
          file TEXT NOT NULL,
          sig TEXT NOT NULL,
          csig TEXT NOT NULL,
          gkey TEXT NOT NULL,
          ctoks TEXT NOT NULL,
          generated INTEGER NOT NULL
        );
        CREATE INDEX idx_name ON decls(name);
        CREATE INDEX idx_module ON decls(module);
        CREATE INDEX idx_kind ON decls(kind);
        CREATE INDEX idx_gkey ON decls(gkey);
        ''')

        n = 0
        max_mtime = 0.0
        dumped_modules: set[str] = set()
        with open(raw_path, encoding='utf-8') as f:
            raw_mtime = os.fstat(f.fileno()).st_mtime
            for line in f:
                line = line.strip()
                if not line:
                    continue
                d = json.loads(line)
                mod = d['module']
                dumped_modules.add(mod)
                raw_name = d['name']
                name = demangle(raw_name, mod) if d.get('isPrivate') else raw_name
                rel = mod.replace('.', '/') + '.lean'
                file = rel if (lean_root / rel).exists() else ''
                ty = d.get('type', '')
                cs = canon(ty)
                toks = ' '.join(sorted(sig_tokens(cs)))
                gen = 1 if (GENERATED_RE.search(name) or d['kind'] == 'axiom') else 0
                # Group key for duplicate detection: theorems group by canonical
                # type only (proofs are irrelevant); defs also embed the body.
                # ppExpr preserves binder names, so alpha-normalize non-huge
                # def bodies with canon() so binder-only renames group together.
                if d['kind'] == 'def':
                    raw_body = d.get('value') or ''
                    if not gen and len(raw_body) <= 16384:
                        body = canon(raw_body)
                    else:
                        body = re.sub(r'\s+', ' ', raw_body).strip()
                    gk = cs + '\n:=\n' + body
                else:
                    gk = cs
                cur.execute(
                    'INSERT INTO decls(name,kind,private,module,file,sig,csig,gkey,ctoks,generated)'
                    ' VALUES(?,?,?,?,?,?,?,?,?,?)',
                    (name, d['kind'], 1 if d.get('isPrivate') else 0, mod, file,
                     ty, cs, gk, toks, gen))
                n += 1
                if n % 20000 == 0:
                    print(f'  {n}...', file=sys.stderr, flush=True)

        if n == 0:
            raise RuntimeError(
                f'error: {raw_path} contained 0 declarations; refusing to overwrite {db_path}'
            )

        if mods_path.is_file():
            for line in mods_path.read_text(encoding='utf-8').splitlines():
                m = line.strip()
                if m:
                    dumped_modules.add(m)

        expected_modules = set(collect_tinylamb_modules(lean_root).keys())
        missing_modules = sorted(expected_modules - dumped_modules)
        if missing_modules:
            sample = ', '.join(missing_modules[:10])
            raise RuntimeError(
                f'error: {len(missing_modules)} of {len(expected_modules)} TinylambOpt modules '
                f'missing from lemma index dump (e.g. {sample}); refusing to overwrite {db_path}'
            )

        # newest source mtime for staleness checks
        for root, dirs, files in os.walk(lean_root):
            dirs[:] = [d for d in dirs if d != '.lake' and not d.startswith('.')]
            for fn in files:
                if fn.endswith('.lean'):
                    try:
                        max_mtime = max(max_mtime, os.path.getmtime(os.path.join(root, fn)))
                    except OSError:
                        pass

        meta = {
            'built_at': time.strftime('%Y-%m-%dT%H:%M:%SZ', time.gmtime()),
            'max_src_mtime': str(max_mtime),
            'n_decls': str(n),
            'n_modules': str(len(dumped_modules)),
            'expected_modules': str(len(expected_modules)),
            'raw_jsonl_mtime': str(raw_mtime),
        }
        cur.executemany('INSERT INTO meta VALUES(?,?)', meta.items())
        con.commit()
        con.execute('VACUUM')
        con.close()
        con = None
        os.replace(tmp_db, db_path)
    except BaseException:
        if con is not None:
            try:
                con.close()
            except Exception:
                pass
        for suf in ('', '-journal', '-wal', '-shm'):
            try:
                Path(f'{tmp_db}{suf}').unlink(missing_ok=True)
            except OSError:
                pass
        raise
    print(
        f'built {db_path} ({n} decls, {len(expected_modules)} modules, {time.time()-t0:.1f}s)',
        file=sys.stderr,
    )
    return n, len(expected_modules)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument(
        '--list-roots',
        action='store_true',
        help='Print minimal root TinylambOpt modules covering every .lean file and exit.',
    )
    args = ap.parse_args()
    if args.list_roots:
        for mod in find_minimal_roots(collect_tinylamb_modules(LEAN)):
            print(mod)
        return
    try:
        build_index()
    except (FileNotFoundError, RuntimeError) as exc:
        sys.exit(str(exc))


if __name__ == '__main__':
    main()
