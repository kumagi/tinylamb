#!/usr/bin/env python3
"""File the goal-theorem groups suppressed by the earlier head-const bug.

Single-constant csig groups (theorem : X.Goal / ¬X.Goal) that survived
pair/token coverage in the kernel scan but were dropped by the buggy
last-segment head check. Re-checks coverage with a *distinctive* suffix
(last-2/3 dotted segments) against fresh tracker data, then emits payloads.
"""
import argparse, json, re, sqlite3, sys
from collections import defaultdict, Counter
from pathlib import Path

LEAN = str(Path(__file__).resolve().parent.parent)
sys.path.insert(0, LEAN + '/scripts')
from lemma_canon import TOK
from kernel_dup_scan import is_pair_covered, locate_in_index, validate_coverage_inputs

SINGLE = re.compile(r'^¬?[A-Z][\w\']*(\.[A-Za-z_][\w\']*)*$')

def mod2file(m): return m.replace('.', '/') + '.lean'
def base(n): return n.split('.')[-1]

def const_covered(csig, raw_toks, goal_toks):
    """csig is a single (optionally negated) constant; check whether any
    distinctive suffix (>=2 trailing segments) appears in issue sig tokens."""
    s = csig.strip()
    if s.startswith('¬'):
        s = s[1:].strip()
    segs = s.split('.')
    if len(segs) < 3:
        return False
    for k in (2, 3, 4):
        if len(segs) >= k:
            suf = '.'.join(segs[-k:])
            if suf in raw_toks:
                return True
    # issue sigs may write a partial dotted path; goal-ish tokens only
    for t in goal_toks:
        if '.' in t and (s.endswith('.' + t) or t.endswith('.' + s) or s == t):
            return True
    return False


def goal_label(csig):
    s = csig.strip().lstrip('¬').strip()
    segs = s.split('.')
    # prefer the segment before '.Goal' plus '.Goal', else last 2 segs
    if len(segs) >= 2:
        return '.'.join(segs[-2:])
    return s


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--pair-index', default='/tmp/pair_index_fresh.json')
    ap.add_argument('--canon-issue', default='/tmp/canon_issue_v2.json')
    ap.add_argument('--decls-all', default='/tmp/decls_all.json')
    ap.add_argument('--index-db', default=LEAN + '/.lake/lemma_index/index.sqlite')
    ap.add_argument('--out', default='/tmp/payloads_goal.json')
    ap.add_argument('--max-age-hours', type=float, default=24.0)
    ap.add_argument('--max-skew-seconds', type=float, default=300.0)
    ap.add_argument('--allow-stale', action='store_true')
    args = ap.parse_args(argv)

    validate_coverage_inputs(
        args.pair_index,
        args.canon_issue,
        args.decls_all,
        index_path=args.index_db,
        max_age_sec=args.max_age_hours * 3600.0,
        max_skew_sec=args.max_skew_seconds,
        allow_stale=args.allow_stale,
    )

    # ---------- coverage data ----------
    with open(args.pair_index) as f:
        pi = json.load(f)
    pair_base = defaultdict(set)
    for k in pi:
        f_part, n = k.split('|', 1)
        pair_base[(f_part, n.split('.')[-1])].add(k)

    with open(args.canon_issue) as f:
        cov = json.load(f)
    # tokens from issue canon sigs that look like goal/prop constants
    raw_toks = set()
    goal_toks = set()
    for csig in cov['canon_issue']:
        for t in TOK.findall(csig):
            raw_toks.add(t)
            if '.' in t and (t.endswith('Goal') or '.Goal' in t):
                goal_toks.add(t)

    # ---------- source decls for lines ----------
    with open(args.decls_all) as f:
        decls = json.load(f)
    by_file = defaultdict(list)
    for d in decls:
        by_file[d['file']].append(d)

    # ---------- group single-const theorems ----------
    con = sqlite3.connect(args.index_db)
    rows = con.execute("""SELECT name,kind,private,module,file,sig,csig,gkey FROM decls
                          WHERE kind='theorem' AND generated=0""").fetchall()
    groups = defaultdict(list)
    for r in rows:
        if SINGLE.match(r[5].strip()):
            groups[r[6]].append(r)
    multi = {k: v for k, v in groups.items() if len(v) >= 2}
    print('single-const groups:', len(multi))

    cands = []
    for gkey, mem in multi.items():
        keys = [(mod2file(r[3]), base(r[0])) for r in mem]
        if is_pair_covered(keys, pair_base):
            continue
        if const_covered(mem[0][5], raw_toks, goal_toks):
            continue
        cands.append((gkey, mem))
    print('uncovered candidates:', len(cands))

    payloads = []
    for gkey, mem in cands:
        csig = mem[0][5]
        neg = csig.strip().startswith('¬')
        gl = goal_label(csig)
        n_priv = sum(1 for r in mem if r[2])
        n_files = len({mod2file(r[3]) for r in mem})
        same_file = n_files == 1
        names = sorted({base(r[0]) for r in mem})
        shown = names[:3]
        name_str = ', '.join(f'`{n}`' for n in shown) + (f' ほか {len(names)-3} 名' if len(names) > 3 else '')
        prop = f'`{gl}`' + (' の否定' if neg else '')
        title = f"[lean][重複] theorem {name_str} が {n_files} ファイルで同一命題（{prop}） — canonical を 1 つに絞って重複排除"
        if len(title) > 157:
            title = title[:154].rstrip() + '...'
        locs = []
        for r in mem[:60]:
            locs += locate_in_index(by_file, mod2file(r[3]), r[0])
        if len(mem) > 60:
            locs.append(f"- … ほか {len(mem)-60} 箇所")
        sig = csig[:200].replace('\n', ' ')
        same_note = '同一ファイル内での重複です。' if same_file else ''
        body = f"""場所:
{chr(10).join(locs)}

種別: 重複／保守性（証明ブックの合理化）。{same_note}
検出: カーネル型の正規化一致。命題は単一の goal 定数 `{gl}`{'（否定形）' if neg else ''} への参照で、α変種・記法差・名前解決差を吸収した上で完全一致です。

シグネチャ（カーネル pretty-print、先頭のみ）:
```
{sig}
```

対応: AGENTS.md の規約どおり、モデル共通モジュールに public 宣言を 1 つ置き、各ファイルはそれを import/open してローカル定義を削除してください。private コピーは `private` 修飾を外して公開側へ移すのが筋です。
"""
        payloads.append({'title': title, 'body': body,
                         'status': 'open', 'severity': 'normal',
                         'tags': ['dedup', 'lean', 'kernel-scan', 'goal-thm', 'private' if n_priv else 'public', '重複']})

    with open(args.out, 'w', encoding='utf-8') as f:
        json.dump(payloads, f, ensure_ascii=False)
    print('payloads:', len(payloads))
    print('size dist:', Counter(min(len(m), 10) for _, m in cands).most_common(10))


if __name__ == '__main__':
    main()
