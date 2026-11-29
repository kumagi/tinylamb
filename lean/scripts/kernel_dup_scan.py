#!/usr/bin/env python3
"""Kernel-level duplicate scan: group decls by gkey (canon type for theorems,
canon type + ppExpr body for defs), subtract tracker coverage, emit payloads.

Requires the lemma index: run scripts/rebuild_lemma_index.sh first.

Coverage inputs (regenerate when stale — they only live in /tmp):
  /tmp/decls_all.json        - python3 scripts/dump_source_decls.py . /tmp/decls_all.json
  /tmp/pair_index_fresh.json - python3 scripts/build_tracker_coverage.py \\
                               <issues.json> /tmp
  /tmp/canon_issue_v2.json   - (same command)
  where <issues.json> is `curl -sS "$TRACKER/api/issues?status=all&archived=all&limit=all"`.

Output: /tmp/payloads_kernel.json (feed to a POST loop against /api/issues).

Coverage caveats learned the hard way:
- tracker-side decl names may contain `?`/`!`; the extraction regexes in
  build_tracker_coverage.py must keep them or pair coverage silently drops
  those declarations (this caused a batch of duplicate filings once).
- issue bodies may mix `file:line — name` locations with bare `file.lean`
  mentions; the pair index unions both, so partially-located issues still
  cover their bare files.
- single-constant csigs (`theorem : X.Goal`) are matched by distinctive
  dotted suffixes only — last-segment matching over-covers (`Goal` appears
  in every goal issue).
"""
import json, re, sqlite3, sys
from pathlib import Path
from collections import defaultdict, Counter

LEAN = str(Path(__file__).resolve().parent.parent)
sys.path.insert(0, LEAN + '/scripts')
from lemma_canon import TOK

# auto-generated companion decls (structure/inductive helpers, equation compiler)
GEN_SUFFIX = re.compile(
    r'(\.(injEq|inj|noConfusion|ctorIdx|casesOn|recOn|brecOn|rec|cases|below|induct|'
    r'sizeOf_spec|_sizeOf_\d+|_impl|_sunfold|_unsafe_rec|_f|_default|_inherited_default|'
    r'_sparseCasesOn_\d+|_match_\d+|match_\d+|splitter(_\d+)?|_closed_\d+|_lam_\d+|'
    r'_unary|unary|fix|eq_\d+|_eq_\d+|proof_\d+|_proof_\d+)'
    r'|(^|\.)(brecOn|noConfusion|injEq|inj|ctorIdx|casesOn|recOn|sizeOf_spec|_default)$)')

def is_gen(name):
    return bool(GEN_SUFFIX.search(name))

def mod2file(m): return m.replace('.', '/') + '.lean'
def base(n): return n.split('.')[-1]

def bt_of(csig):
    c = Counter()
    for t in TOK.findall(csig):
        c[t.split('.')[-1] if '.' in t else t] += 1
    return c

SINGLE_CONST = re.compile(r'^¬?[A-Z][\w\']*(\.[A-Za-z_][\w\']*)*$')

def const_covered(csig, raw_toks, goal_toks):
    """csig is a single (optionally negated) constant; check whether any
    distinctive suffix (>=2 trailing segments) appears in issue sig tokens.
    Last-segment-only matching over-covers: `Goal` appears in every
    goal-issue signature."""
    if not SINGLE_CONST.match(csig.strip()):
        return False
    s = csig.strip()
    if s.startswith('¬'):
        s = s[1:].strip()
    segs = s.split('.')
    if len(segs) < 3:
        return False
    for k in (2, 3, 4):
        if len(segs) >= k:
            if '.'.join(segs[-k:]) in raw_toks:
                return True
    for t in goal_toks:
        if '.' in t and (s.endswith('.' + t) or t.endswith('.' + s) or s == t):
            return True
    return False

# ---- load coverage data ----
pi = json.load(open('/tmp/pair_index_fresh.json'))
pair_base = defaultdict(set)
for k in pi:
    f, n = k.split('|', 1)
    pair_base[(f, n.split('.')[-1])].add(k)

cov = json.load(open('/tmp/canon_issue_v2.json'))
btoks, trunc = cov['btoks'], cov['trunc']
tok2iss = {json.dumps(b, sort_keys=True) for b in btoks.values()}
raw_toks, goal_toks = set(), set()
for csig in cov['canon_issue']:
    for t in TOK.findall(csig):
        raw_toks.add(t)
        if '.' in t and (t.endswith('Goal') or '.Goal' in t):
            goal_toks.add(t)
trunc_ps = [tp for tp, _ in trunc if len(tp) >= 40]

# ---- source decls for line numbers ----
decls = json.load(open('/tmp/decls_all.json'))
by_file = defaultdict(list)
for d in decls:
    by_file[d['file']].append(d)

def locate(file, kname):
    """Return 'file:line — `name` (vis, kind)' for the decl whose source name
    is the longest dot-suffix of the kernel name within this file."""
    cands = [d for d in by_file.get(file, [])
             if kname == d['name'] or kname.endswith('.' + d['name'])
             or d['name'].endswith('.' + kname)]
    if not cands:
        return [f"- `{file}` — `{base(kname)}` (location not in source index)"]
    # most-qualified (longest) source name wins; ties -> list up to 3
    best = max(len(d['name']) for d in cands)
    hits = [d for d in cands if len(d['name']) == best][:3]
    out = []
    for h in hits:
        vis = 'private' if h['private'] else 'public'
        out.append(f"- `{file}:{h['line']}` — `{h['name']}` ({vis}, {h['kind']})")
    if len(cands) > 3:
        out.append(f"- … 同ファイル内に同名候補 {len(cands)-3} 件")
    return out

# ---- group ----
con = sqlite3.connect(LEAN + '/.lake/lemma_index/index.sqlite')
rows = con.execute("""SELECT name,kind,private,module,file,sig,csig,gkey FROM decls
                      WHERE kind IN ('theorem','def') AND generated=0""").fetchall()
groups = defaultdict(list)
for r in rows:
    groups[r[7]].append(r)  # r[7] = gkey (r[6] = csig)
multi = {k: v for k, v in groups.items() if len(v) >= 2}

cands = []
for gkey, mem in multi.items():
    # drop groups whose members are all auto-generated companions
    if all(is_gen(r[0]) for r in mem):
        continue
    kinds = {r[1] for r in mem}
    # coverage: pair-based
    keys = [(mod2file(r[3]), base(r[0])) for r in mem]
    pcov = sum(1 for k in keys if k in pair_base)
    if pcov >= (len(mem) + 1) // 2:
        continue
    # coverage: exact token-multiset (theorems only)
    if kinds == {'theorem'}:
        b = bt_of(mem[0][6])  # csig
        if 4 <= len(b) <= 200 and json.dumps(dict(b), sort_keys=True) in tok2iss:
            continue
        csig = mem[0][6]
        if const_covered(csig, raw_toks, goal_toks):
            continue
        if any(csig.startswith(tp) or tp.startswith(csig) for tp in trunc_ps):
            continue
    cands.append((gkey, mem))

print('candidate groups:', len(cands))

# ---- payloads ----
payloads = []
for gkey, mem in cands:
    kinds = sorted({r[1] for r in mem})
    n_priv = sum(1 for r in mem if r[2])
    n_files = len({mod2file(r[3]) for r in mem})
    same_file = n_files == 1
    names = sorted({base(r[0]) for r in mem})
    shown = names[:4]
    name_str = ', '.join(f'`{n}`' for n in shown) + (f' ほか {len(names)-4} 名' if len(names) > 4 else '')
    if n_priv:
        title = f"[lean][重複] private 宣言 {name_str} が {n_files} ファイルで同一カーネルシグネチャ — 共通モジュールへ公開して重複排除"
    else:
        title = f"[lean][重複] 宣言 {name_str} が {n_files} ファイルで同一カーネルシグネチャ — canonical を 1 つに絞って重複排除"
    if len(title) > 200:
        title = title[:197] + '...'
    # locations: every member, capped
    locs = []
    for r in mem[:60]:
        locs += locate(mod2file(r[3]), r[0])
    if len(mem) > 60:
        locs.append(f"- … ほか {len(mem)-60} 箇所")
    if 'def' in kinds:
        body_txt = gkey.split('\n:=\n', 1)[1] if '\n:=\n' in gkey else ''
        sig = (mem[0][5][:120] + ' := ' + body_txt[:140]).replace('\n', ' ')
    else:
        sig = mem[0][5][:220].replace('\n', ' ')  # raw ppExpr type
    body_note = ''
    if 'def' in kinds:
        body_note = ' def/abbrev はカーネル本体（ppExpr）も一致しています。'
    same_note = '同一ファイル内での重複です。' if same_file else ''
    body = f"""場所:
{chr(10).join(locs)}

種別: 重複／保守性（証明ブックの合理化）。{same_note}
検出: カーネル型（および def は本体）の正規化一致により、記法・名前解決・α変種の差を吸収した上での完全一致です。{body_note}

シグネチャ（カーネル pretty-print、先頭のみ）:
```
{sig}
```

対応: AGENTS.md の規約どおり、モデル共通モジュールに public 宣言を 1 つ置き、各ファイルはそれを import/open してローカル定義を削除してください。private コピーは `private` 修飾を外して公開側へ移すのが筋です。
"""
    payloads.append({'title': title, 'body': body,
                     'status': 'open', 'severity': 'normal',
                     'tags': ['dedup', 'lean', 'kernel-scan', 'private' if n_priv else 'public', '重複']})

json.dump(payloads, open('/tmp/payloads_kernel.json', 'w'), ensure_ascii=False)
print('payloads:', len(payloads))
print('size dist:', Counter(min(len(m), 10) for _, m in cands).most_common(10))
print('kinds:', Counter(tuple(sorted({r[1] for r in m})) for _, m in cands).most_common())
