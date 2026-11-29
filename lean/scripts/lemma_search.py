#!/usr/bin/env python3
"""Search the lemma index for existing TinylambOpt declarations.

Usage (from anywhere):
  python3 lean/scripts/lemma_search.py "QUERY" [options]

QUERY is a Lean signature, with or without the declaration name:
  "(xs : List Nat) : xs.Nodup → xs.length = xs.eraseDups.length"
  "∀ (l : List α), l.Pairwise (· ≤ ·) → Sorted l"
  "nsum_append"                      (name / token search)
  "theorem foo (a b : Nat) : a + b = b + a := by"   (name + sig; := tail ignored)

Options:
  --top N        max results (default 15)
  --exact        only alpha-canonical signature equality
  --name SUB     substring match on declaration name
  --contains T   every token T must appear in the signature (repeatable, AND)
  --kind K,...   kinds: theorem,def,axiom,inductive,ctor,rec,opaque,quot,all
                 (default: theorem,def)
  --private      include private declarations (default: excluded)
  --all          include generated/auxiliary decls and all kinds

If the index is missing or stale, the script prints the rebuild command:
  bash lean/scripts/rebuild_lemma_index.sh
"""
import os, re, sqlite3, sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from lemma_canon import canon, sig_tokens, IDENT

LEAN = Path(__file__).resolve().parent.parent
IDX = LEAN / '.lake' / 'lemma_index'
DB = IDX / 'index.sqlite'

REBUILD = 'bash lean/scripts/rebuild_lemma_index.sh  (from repo root)'


def newest_src_mtime():
    newest = 0.0
    for root, dirs, files in os.walk(LEAN):
        dirs[:] = [d for d in dirs if d != '.lake' and not d.startswith('.')]
        for fn in files:
            if fn.endswith('.lean'):
                try:
                    newest = max(newest, os.path.getmtime(os.path.join(root, fn)))
                except OSError:
                    pass
    return newest


def parse_query(q):
    """-> (name_hint, sig_text). Strips decl keywords/name and := proof tail."""
    s = q.strip()
    # strip leading declaration modifiers/keywords (possibly repeated)
    for _ in range(4):
        s2 = re.sub(r'^(?:(?:private|protected|noncomputable|partial|unsafe|scoped|local)\s+)+', '', s)
        m = re.match(r'^(?:theorem|lemma|def|abbrev|instance|axiom|example|opaque)\s+', s2)
        if m:
            s = s2[m.end():]
        else:
            s = s2
            break
    name_hint = None
    # optional declaration name: ident(.ident)* followed by ':' or ' (' (lookahead)
    m = re.match(r'^(' + IDENT + r'(?:\.' + IDENT + r')*)(?=\s*:|\s+\()', s)
    if m and not s.startswith('('):
        name_hint = m.group(1).split('.')[-1]
        s = s[m.end():].lstrip()
        if s.startswith(':'):
            s = s[1:].lstrip()
    # cut proof body
    idx = s.find(':=')
    if idx >= 0:
        s = s[:idx]
    # forall-ify leading binder groups followed by ':' at top level
    s = forall_ify(s.strip())
    return name_hint, s


def forall_ify(s):
    """`(x : T) (y : U) : body` -> `∀ (x : T) (y : U), body` to match kernel pp style."""
    i = 0
    n = len(s)
    groups = []
    while i < n:
        while i < n and s[i] in ' \t':
            i += 1
        if i < n and s[i] in '({[':
            from lemma_canon import matching_close, split_top
            j = matching_close(s, i)
            if j < 0:
                break
            inner = s[i + 1:j]
            # binder-shaped iff it has a top-level ':' inside
            if split_top(inner, ':') > 0:
                groups.append(s[i:j + 1])
                i = j + 1
                continue
        break
    if not groups:
        return s
    # after groups, expect ':' (possibly after whitespace)
    k = i
    while k < n and s[k] in ' \t':
        k += 1
    if k < n and s[k] == ':':
        body = s[k + 1:].strip()
        return '∀ ' + ' '.join(groups) + ', ' + body
    return s


def load_db():
    if not DB.exists():
        sys.exit(f'lemma index not found: {DB}\nRebuild it with:\n  {REBUILD}')
    con = sqlite3.connect(DB)
    meta = dict(con.execute('SELECT key, value FROM meta'))
    return con, meta


def staleness_warning(con, meta):
    stored = float(meta.get('max_src_mtime', '0'))
    cur = newest_src_mtime()
    if cur > stored + 1:
        import datetime
        bt = meta.get('built_at', '?')
        print(f'# warning: index may be stale (built {bt}; newest .lean is newer). '
              f'Rebuild: {REBUILD}', file=sys.stderr)


def fetch_filtered(con, args):
    kinds = args.kinds
    sql = 'SELECT id,name,kind,private,module,file,sig,csig,ctoks,generated FROM decls WHERE 1=1'
    params = []
    if kinds != 'all':
        sql += ' AND kind IN (%s)' % ','.join('?' * len(kinds))
        params += kinds
    if not args.private:
        sql += ' AND private = 0'
    if not args.all_:
        sql += ' AND generated = 0'
    return con.execute(sql, params).fetchall()


def score_row(row, qcsig, qtoks, name_hint):
    cid, name, kind, priv, module, file, sig, csig, ctoks, gen = row
    dt = set(ctoks.split()) if ctoks else set()
    inter = len(qtoks & dt)
    if inter == 0 and csig != qcsig:
        return None
    recall = inter / max(1, len(qtoks))
    prec = inter / max(1, len(dt))
    score = 2.0 * recall + prec
    if csig == qcsig:
        score += 100.0
    elif qcsig and (csig.startswith(qcsig) or qcsig.startswith(csig)):
        score += 30.0
    if name_hint and name_hint == name.split('.')[-1]:
        score += 15.0
    elif name_hint and name_hint in name.split('.'):
        score += 8.0
    return score


def main():
    args = sys.argv[1:]
    top = 15
    exact_only = False
    name_q = None
    contains = []
    kinds = ['theorem', 'def']
    include_private = False
    include_all = False
    query_parts = []
    i = 0
    while i < len(args):
        a = args[i]
        if a == '--top' and i + 1 < len(args):
            top = int(args[i + 1]); i += 2
        elif a == '--exact':
            exact_only = True; i += 1
        elif a == '--name' and i + 1 < len(args):
            name_q = args[i + 1]; i += 2
        elif a == '--contains' and i + 1 < len(args):
            contains.append(args[i + 1]); i += 2
        elif a == '--kind' and i + 1 < len(args):
            kinds = args[i + 1].split(','); i += 2
        elif a == '--private':
            include_private = True; i += 1
        elif a == '--all':
            include_all = True; kinds = 'all'; include_private = True; i += 1
        else:
            query_parts.append(a); i += 1
    query = ' '.join(query_parts).strip()

    con, meta = load_db()
    staleness_warning(con, meta)

    class A: pass
    a = A()
    a.kinds = kinds if kinds == 'all' else kinds
    a.private = include_private
    a.all_ = include_all

    rows = fetch_filtered(con, a)

    # explicit filters and bare-name lookup
    if name_q is not None or contains:
        if name_q is not None:
            nq = name_q.lower()
            rows = [r for r in rows if nq in r[1].lower()]
        for t in contains:
            tt = t.lower()
            rows = [r for r in rows
                    if tt in {x.lower() for x in r[8].split()}
                    or tt == r[1].split('.')[-1].lower()]
        rows.sort(key=lambda r: r[1])
        print_results(rows[:top], meta)
        return

    if not query:
        sys.exit('usage: lemma_search.py "signature-or-name" [--top N] [--exact] '
                 '[--name SUB] [--contains TOK] [--kind K,..] [--private] [--all]')

    # a lone identifier is a name lookup, not a signature
    if re.fullmatch(IDENT, query.strip()):
        qn = query.strip().lower()
        hits = [r for r in rows if qn in r[1].lower()]
        hits.sort(key=lambda r: (r[1].split('.')[-1].lower() != qn, r[1]))
        print_results(hits[:top], meta, header=f'name ~ {query.strip()}')
        return

    name_hint, sig_text = parse_query(query)
    qcsig = canon(sig_text) if sig_text else ''
    qtoks = sig_tokens(qcsig)

    scored = []
    for r in rows:
        s = score_row(r, qcsig, qtoks, name_hint)
        if s is not None and (not exact_only or r[7] == qcsig):
            scored.append((s, r))
    scored.sort(key=lambda x: -x[0])
    print_results([r for _, r in scored[:top]], meta,
                  header=f'query: {sig_text[:120]}\ncanon: {qcsig[:160]}')


def print_results(rows, meta, header=''):
    if header:
        print(header)
    print(f'# {len(rows)} result(s) (index built {meta.get("built_at","?")}, '
          f'{meta.get("n_decls","?")} decls)')
    for i, r in enumerate(rows, 1):
        cid, name, kind, priv, module, file, sig, csig, ctoks, gen = r
        flags = []
        if priv:
            flags.append('private')
        if gen:
            flags.append('gen')
        fl = f' [{",".join(flags)}]' if flags else ''
        loc = file if file else module
        print(f'{i}. {name}  ({kind}{fl})  {loc}')
        disp = sig.replace('\n', ' ').replace('  ', ' ')
        if len(disp) > 220:
            disp = disp[:217] + '...'
        print(f'   {disp}')


if __name__ == '__main__':
    main()
