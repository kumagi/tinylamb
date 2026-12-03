#!/usr/bin/env python3
"""Build .lake/lemma_index/index.sqlite from .lake/lemma_index/raw.jsonl.

Run via scripts/rebuild_lemma_index.sh (or directly after DumpLemmaIndex.lean).
"""
import json, os, re, sqlite3, sys, tempfile, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lemma_canon import canon, sig_tokens

LEAN = Path(__file__).resolve().parent.parent
IDX = LEAN / '.lake' / 'lemma_index'
RAW = IDX / 'raw.jsonl'
DB = IDX / 'index.sqlite'

GENERATED_RE = re.compile(
    r'(_proof_\d|\.ax_\d|_native\.|\.eq_\d|_unary\.|\.match_\d|_cstage|_mutual\.|'
    r'_closed_|_lam_|\.splitter|_proof\b|_simp_\d|brecOn|_unary|\.casesOn\.|\.rec\.|'
    r'ctor_|\.ctor_|_mk\.|induct$|_induct\.|\.below$|\.elim!|_unary)')


def demangle(name, module):
    """`_private.<mod>.<idx>.<orig>` -> <orig>."""
    pref = f'_private.{module}.'
    if name.startswith(pref):
        rest = name[len(pref):]
        if '.' in rest:
            return rest.split('.', 1)[1]
    return name


def main():
    if not RAW.exists():
        sys.exit(f'error: {RAW} not found; run DumpLemmaIndex.lean first')
    t0 = time.time()
    IDX.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix='.index.sqlite.', suffix='.tmp', dir=IDX)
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
        with open(RAW, encoding='utf-8') as f:
            raw_mtime = os.fstat(f.fileno()).st_mtime
            for line in f:
                line = line.strip()
                if not line:
                    continue
                d = json.loads(line)
                mod = d['module']
                raw_name = d['name']
                name = demangle(raw_name, mod) if d.get('isPrivate') else raw_name
                rel = mod.replace('.', '/') + '.lean'
                file = rel if (LEAN / rel).exists() else ''
                ty = d.get('type', '')
                cs = canon(ty)
                toks = ' '.join(sorted(sig_tokens(cs)))
                gen = 1 if (GENERATED_RE.search(name) or d['kind'] == 'axiom') else 0
                # Group key for duplicate detection: theorems group by canonical
                # type only (proofs are irrelevant); defs/abbrevs/instances also
                # embed the body. ppExpr output is already alpha-canonical (kernel
                # Exprs are de Bruijn), so bodies need only whitespace folding —
                # running full canon() on huge generated bodies would be O(n^2).
                if d['kind'] == 'def':
                    body = re.sub(r'\s+', ' ', d.get('value') or '').strip()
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
                f'error: {RAW} contained 0 declarations; refusing to overwrite {DB}'
            )

        # newest source mtime for staleness checks
        for root, dirs, files in os.walk(LEAN):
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
            'raw_jsonl_mtime': str(raw_mtime),
        }
        cur.executemany('INSERT INTO meta VALUES(?,?)', meta.items())
        con.commit()
        con.execute('VACUUM')
        con.close()
        con = None
        os.replace(tmp_db, DB)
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
    print(f'built {DB} ({n} decls, {time.time()-t0:.1f}s)', file=sys.stderr)


if __name__ == '__main__':
    main()
