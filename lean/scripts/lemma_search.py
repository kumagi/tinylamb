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
import heapq, os, re, sqlite3, sys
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
    # optional declaration name: ident(.ident)* followed by ':', '(', '{', or '[' (lookahead)
    m = re.match(r'^(' + IDENT + r'(?:\.' + IDENT + r')*)(?=\s*:|\s+[\(\{\[])', s)
    if m and not s.startswith(('(', '{', '[')):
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
        while i < n and s[i].isspace():
            i += 1
        if i < n and s[i] in '({[':
            from lemma_canon import matching_close, split_top
            j = matching_close(s, i)
            if j < 0:
                break
            inner = s[i + 1:j]
            # binder-shaped: has top-level ':', or is a typeclass `[Inst]` / implicit `{α β}` binder
            if (split_top(inner, ':') > 0
                    or (s[i] == '[' and inner.strip())
                    or (s[i] == '{' and inner.strip() and re.fullmatch(r'(?:\s*' + IDENT + r')+\s*', inner))):
                groups.append(s[i:j + 1])
                i = j + 1
                continue
        break
    if not groups:
        return s
    # after groups, expect ':' (possibly after whitespace/newlines)
    k = i
    while k < n and s[k].isspace():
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


def build_where(args, name_subs=(), exact_csig=None):
    clauses = ['1=1']
    params = []
    kinds = args.kinds
    if kinds != 'all' and 'all' not in kinds:
        clauses.append('kind IN (%s)' % ','.join('?' * len(kinds)))
        params += kinds
    if not args.private:
        clauses.append('private = 0')
    if not args.all_:
        clauses.append('generated = 0')
    for sub in name_subs:
        clauses.append('instr(lower(name), ?) > 0')
        params.append(sub.lower())
    if exact_csig is not None:
        clauses.append('csig = ?')
        params.append(exact_csig)
    return ' AND '.join(clauses), params


def fetch_by_ids(con, ids):
    if not ids:
        return []
    placeholders = ','.join('?' * len(ids))
    rows = con.execute(
        f'SELECT id,name,kind,private,module,file,sig,csig,ctoks,generated '
        f'FROM decls WHERE id IN ({placeholders})',
        list(ids),
    ).fetchall()
    by_id = {r[0]: r for r in rows}
    return [by_id[cid] for cid in ids if cid in by_id]


def matches_contains(name, ctoks, contains_lower):
    if not contains_lower:
        return True
    toks = {x.lower() for x in ctoks.split()} if ctoks else set()
    last_seg = name.split('.')[-1].lower()
    return all(tt in toks or tt == last_seg for tt in contains_lower)


def score_candidate(name, csig, ctoks, qcsig, qtoks, name_hint):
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


def score_row(row, qcsig, qtoks, name_hint):
    cid, name, kind, priv, module, file, sig, csig, ctoks, gen = row
    return score_candidate(name, csig, ctoks, qcsig, qtoks, name_hint)


VALID_KINDS = frozenset({
    'theorem', 'def', 'axiom', 'inductive', 'ctor', 'rec', 'opaque', 'quot', 'all',
})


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
        if a == '--':
            query_parts.extend(args[i + 1:])
            break
        elif a == '--top':
            if i + 1 >= len(args):
                sys.exit('error: --top requires an integer argument')
            try:
                top = int(args[i + 1])
            except ValueError:
                sys.exit(f'error: invalid --top value: {args[i + 1]!r}')
            i += 2
        elif a == '--exact':
            exact_only = True; i += 1
        elif a == '--name':
            if i + 1 >= len(args):
                sys.exit('error: --name requires a value')
            name_q = args[i + 1]; i += 2
        elif a == '--contains':
            if i + 1 >= len(args):
                sys.exit('error: --contains requires a value')
            contains.append(args[i + 1]); i += 2
        elif a == '--kind':
            if i + 1 >= len(args):
                sys.exit('error: --kind requires a value')
            raw_kinds = [k.strip() for k in args[i + 1].split(',') if k.strip()]
            if not raw_kinds:
                sys.exit('error: --kind requires at least one kind')
            invalid = [k for k in raw_kinds if k not in VALID_KINDS]
            if invalid:
                sys.exit(
                    f"error: unknown --kind value(s): {', '.join(invalid)} "
                    f"(valid: {', '.join(sorted(VALID_KINDS))})"
                )
            kinds = 'all' if 'all' in raw_kinds else raw_kinds
            i += 2
        elif a == '--private':
            include_private = True; i += 1
        elif a == '--all':
            include_all = True; kinds = 'all'; include_private = True; i += 1
        elif a.startswith('-'):
            sys.exit(f'error: unknown option: {a}')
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

    top = max(0, top)
    contains_lower = [t.lower() for t in contains]

    if not query:
        if exact_only:
            sys.exit('error: --exact requires a signature query')
        if name_q is None and not contains:
            sys.exit('usage: lemma_search.py "signature-or-name" [--top N] [--exact] '
                     '[--name SUB] [--contains TOK] [--kind K,..] [--private] [--all]')
        name_subs = [name_q] if name_q is not None else []
        where_sql, params = build_where(a, name_subs=name_subs)
        if not contains_lower:
            rows = con.execute(
                f'SELECT id,name,kind,private,module,file,sig,csig,ctoks,generated '
                f'FROM decls WHERE {where_sql} ORDER BY name LIMIT ?',
                params + [top],
            ).fetchall()
        else:
            cur = con.execute(
                f'SELECT id,name,ctoks FROM decls WHERE {where_sql}',
                params,
            )
            best = heapq.nsmallest(
                top,
                ((name, cid) for cid, name, ctoks in cur
                 if matches_contains(name, ctoks, contains_lower)),
                key=lambda x: x[0],
            )
            rows = fetch_by_ids(con, [cid for _, cid in best])
        print_results(rows, meta)
        return

    # a lone (possibly qualified) identifier is a name lookup unless --exact asks for signature equality
    if not exact_only and re.fullmatch(IDENT + r'(?:\.' + IDENT + r')*', query):
        qn = query.lower()
        name_subs = [qn] + ([name_q] if name_q is not None else [])
        where_sql, params = build_where(a, name_subs=name_subs)
        if not contains_lower:
            cur = con.execute(
                f'SELECT id,name FROM decls WHERE {where_sql}',
                params,
            )
            best = heapq.nsmallest(
                top,
                ((name.lower() != qn and name.split('.')[-1].lower() != qn, name, cid)
                 for cid, name in cur),
            )
        else:
            cur = con.execute(
                f'SELECT id,name,ctoks FROM decls WHERE {where_sql}',
                params,
            )
            best = heapq.nsmallest(
                top,
                ((name.lower() != qn and name.split('.')[-1].lower() != qn, name, cid)
                 for cid, name, ctoks in cur
                 if matches_contains(name, ctoks, contains_lower)),
            )
        rows = fetch_by_ids(con, [cid for _, _, cid in best])
        print_results(rows, meta, header=f'name ~ {query}')
        return

    name_hint, sig_text = parse_query(query)
    qcsig = canon(sig_text) if sig_text else ''
    qtoks = sig_tokens(qcsig)

    name_subs = [name_q] if name_q is not None else []
    where_sql, params = build_where(
        a, name_subs=name_subs, exact_csig=(qcsig if exact_only else None)
    )
    cur = con.execute(
        f'SELECT id,name,csig,ctoks FROM decls WHERE {where_sql}',
        params,
    )
    best = heapq.nsmallest(
        top,
        (
            (-s, name, cid)
            for cid, name, csig, ctoks in cur
            if matches_contains(name, ctoks, contains_lower)
            and (s := score_candidate(name, csig, ctoks, qcsig, qtoks, name_hint)) is not None
            and (not exact_only or csig == qcsig)
        ),
    )
    rows = fetch_by_ids(con, [cid for _, _, cid in best])
    print_results(rows, meta,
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
