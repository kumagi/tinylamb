#!/usr/bin/env python3
"""File the goal-theorem groups suppressed by the earlier head-const bug.

Single-constant csig groups (theorem : X.Goal / ¬X.Goal) that survived
pair/token coverage in the kernel scan but were dropped by the buggy
last-segment head check. Re-checks coverage with a *distinctive* suffix
(last-2/3 dotted segments) against fresh tracker data, then emits payloads.
"""
import json, re, sqlite3, sys
from collections import defaultdict, Counter
from pathlib import Path

LEAN = str(Path(__file__).resolve().parent.parent)
sys.path.insert(0, LEAN + '/scripts')
from lemma_canon import TOK

SINGLE = re.compile(r'^¬?[A-Z][\w\']*(\.[A-Za-z_][\w\']*)*$')

def mod2file(m): return m.replace('.', '/') + '.lean'
def base(n): return n.split('.')[-1]

# ---------- coverage data ----------
pi = json.load(open('/tmp/pair_index_fresh.json'))
pair_base = defaultdict(set)
for k in pi:
    f, n = k.split('|', 1)
    pair_base[(f, n.split('.')[-1])].add(k)

cov = json.load(open('/tmp/canon_issue_v2.json'))
# tokens from issue canon sigs that look like goal/prop constants
raw_toks = set()
goal_toks = set()
for csig in cov['canon_issue']:
    for t in TOK.findall(csig):
        raw_toks.add(t)
        if '.' in t and (t.endswith('Goal') or '.Goal' in t):
            goal_toks.add(t)

def const_covered(csig):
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

# ---------- source decls for lines ----------
decls = json.load(open('/tmp/decls_all.json'))
by_file = defaultdict(list)
for d in decls:
    by_file[d['file']].append(d)

def locate(file, kname):
    cands = [d for d in by_file.get(file, [])
             if kname == d['name'] or kname.endswith('.' + d['name'])
             or d['name'].endswith('.' + kname)]
    if not cands:
        return [f"- `{file}` — `{base(kname)}` (location not in source index)"]
    best = max(len(d['name']) for d in cands)
    hits = [d for d in cands if len(d['name']) == best][:3]
    out = []
    for h in hits:
        vis = 'private' if h['private'] else 'public'
        out.append(f"- `{file}:{h['line']}` — `{h['name']}` ({vis}, {h['kind']})")
    if len(cands) > 3:
        out.append(f"- … 同ファイル内に同名候補 {len(cands)-3} 件")
    return out

# ---------- group single-const theorems ----------
con = sqlite3.connect(LEAN + '/.lake/lemma_index/index.sqlite')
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
    pcov = sum(1 for k in keys if k in pair_base)
    if pcov >= (len(mem) + 1) // 2:
        continue
    if const_covered(mem[0][5]):
        continue
    cands.append((gkey, mem))
print('uncovered candidates:', len(cands))

def goal_label(csig):
    s = csig.strip().lstrip('¬').strip()
    segs = s.split('.')
    # prefer the segment before '.Goal' plus '.Goal', else last 2 segs
    if len(segs) >= 2:
        return '.'.join(segs[-2:])
    return s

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
        locs += locate(mod2file(r[3]), r[0])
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

json.dump(payloads, open('/tmp/payloads_goal.json', 'w'), ensure_ascii=False)
print('payloads:', len(payloads))
print('size dist:', Counter(min(len(m), 10) for _, m in cands).most_common(10))
