#!/usr/bin/env python3
"""Alpha-canonicalize Lean signatures: rename bound variables to b0,b1,... by binding order.

Shared by build_lemma_index.py (index side) and lemma_search.py (query side),
so both must apply identical normalization.
"""
import re

IDENT = r"(?:[^\W\d_]|_|«)[\w'»]*"


def matching_close(s, i):
    """i points at an opener ( [ { — return index of matching closer."""
    pairs = {'(': ')', '[': ']', '{': '}'}
    op, cl = s[i], pairs[s[i]]
    depth = 0
    j = i
    in_str = False
    while j < len(s):
        c = s[j]
        if c == '"':
            in_str = not in_str
        if not in_str:
            if c in '([{':
                depth += 1
            elif c in ')]}':
                depth -= 1
                if depth == 0:
                    return j
        j += 1
    return -1


def split_top(s, seps=':'):
    """Split at first top-level occurrence of any sep char (respecting nesting)."""
    depth = 0
    instr = False
    for i, c in enumerate(s):
        if c == '"':
            instr = not instr
        if instr:
            continue
        if c in '([{':
            depth += 1
        elif c in ')]}':
            depth -= 1
        elif depth == 0 and c in seps:
            return i
    return -1


def binder_events(s):
    """Return list of (pos, [names]) binding events in order of position."""
    events = []
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if c in '([{':
            j = matching_close(s, i)
            if j > 0:
                inner = s[i + 1:j]
                k = split_top(inner, ':')
                if k > 0:
                    names_part = inner[:k]
                    toks = re.findall(IDENT, names_part)
                    stripped = re.sub(IDENT, '', names_part)
                    stripped = stripped.replace(',', '').strip()
                    if toks and stripped == '':
                        events.append((i, toks))
            i += 1
        elif s.startswith('∀', i) or s.startswith('fun', i) or s.startswith('∃', i):
            m = re.match(r"(∀|fun'?|∃)\s*", s[i:])
            if m:
                kw = m.group(1)
                p = i + m.end()
                names = []
                if kw.startswith('fun') and p < n and s[p] == '(':
                    j = matching_close(s, p)
                    if j > 0:
                        inner = s[p + 1:j]
                        for part in re.split(r',', inner):
                            names += re.findall(IDENT, part)
                else:
                    q = p
                    while q < n:
                        mm = re.match(r'\s*(' + IDENT + r')', s[q:])
                        if mm:
                            names.append(mm.group(1))
                            q += mm.end()
                            continue
                        if re.match(r'\s*(?:∈|,|=>|↦)', s[q:]):
                            break
                        break
                if names:
                    events.append((i, names))
            i += 1
        else:
            i += 1
    events.sort(key=lambda e: e[0])
    return events


_ASCII = [
    ('<->', '↔'), ('->', '→'), ('↦', '=>'),
    ('/\\', '∧'), ('\\/', '∨'), ('~/', '¬'),
]


def pre_norm(s):
    """Fold common ASCII spellings into the unicode forms ppExpr emits."""
    s = s.replace('↦', '=>')
    for a, b in _ASCII:
        s = s.replace(a, b)
    s = re.sub(r'\bforall\b', '∀', s)
    s = re.sub(r'\bexists\b', '∃', s)
    return s


def _smallest_hole_group(s):
    """Return (i, j) of the smallest bracketed span containing '·', else None."""
    best = None
    i = 0
    n = len(s)
    while i < n:
        if s[i] in '([{':
            j = matching_close(s, i)
            if j > 0:
                inner = s[i + 1:j]
                if '·' in inner and (best is None or j - i < best[1] - best[0]):
                    best = (i, j)
        i += 1
    return best


def expand_holes(s):
    """Expand `·` placeholders into explicit `fun` binders, innermost first.

    `(· + 1)` -> `(fun «h0» => «h0» + 1)`; `(· + ·)` -> `(fun «h0» «h1» => «h0» + «h1»)`.
    Fresh «hN» names are collision-proof and get alpha-renamed by canon() later.
    """
    while True:
        g = _smallest_hole_group(s)
        if g is None:
            return s
        i, j = g
        inner = s[i + 1:j]
        cnt = inner.count('·')
        names = [f'«h{k}»' for k in range(cnt)]
        parts = inner.split('·')
        new_inner = parts[0]
        for k, p in enumerate(parts[1:]):
            new_inner += names[k] + p
        s = s[:i + 1] + f'fun {" ".join(names)} => {new_inner}' + s[j:]


def _fun_atoms(s, j):
    """Parse binder atoms after `fun` starting at j; return (atoms, pos_of_arrow_or_-1)."""
    atoms = []
    n = len(s)
    while j < n:
        while j < n and s[j] == ' ':
            j += 1
        if j >= n:
            return atoms, -1
        if s.startswith('=>', j):
            return atoms, j
        if s[j] in '([{':
            k = matching_close(s, j)
            if k < 0:
                return atoms, -1
            atoms.append(s[j:k + 1])
            j = k + 1
        else:
            m = re.match(IDENT, s[j:])
            if not m:
                return atoms, -1
            atoms.append(m.group(0))
            j += m.end()
    return atoms, -1


def split_fun_binders(s):
    """Rewrite `fun a b => e` as `fun a => fun b => e` so nested-fun spellings
    of the same lambda share one canonical form. Runs after alpha-renaming, so
    bound names are already bN; paren binders may still carry type ascriptions."""
    out = []
    i = 0
    n = len(s)
    while i < n:
        if (s.startswith('fun', i) and (i == 0 or not (s[i - 1].isalnum() or s[i - 1] in "_'»"))
                and i + 3 < n and s[i + 3] in ' ('):
            atoms, arrow = _fun_atoms(s, i + 3)
            if arrow > 0 and len(atoms) >= 2:
                pieces = []
                for a in atoms:
                    if a[0] == '(':
                        inner = a[1:-1]
                        kk = split_top(inner, ':')
                        if kk > 0:
                            names = re.findall(IDENT, inner[:kk])
                            if len(names) > 1:
                                tail = inner[kk:]
                                for nm in names:
                                    pieces.append(f'({nm} {tail.strip()})')
                                continue
                    pieces.append(a)
                if len(pieces) >= 2:
                    out.append(''.join(f'fun {p} => ' for p in pieces))
                    i = arrow + 2
                    continue
        out.append(s[i])
        i += 1
    return ''.join(out)


def canon(sig):
    sig = pre_norm(sig)
    sig = expand_holes(sig)
    events = binder_events(sig)
    name2canon = {}
    counter = [0]
    for pos, names in events:
        for nm in names:
            if nm not in name2canon:
                name2canon[nm] = f'b{counter[0]}'
                counter[0] += 1
    out = sig
    for nm, cn in sorted(name2canon.items(), key=lambda kv: -len(kv[0])):
        pat = re.compile(r'(?<![\w\'».])' + re.escape(nm) + r'(?![\w\'»])')
        out = pat.sub(cn, out)
    out = split_fun_binders(out)
    out = re.sub(r'\s+', ' ', out).strip()
    # universe params print as u_1, u_2, ... per declaration; normalize.
    out = re.sub(r'\bu_\d+\b', 'u', out)
    return out


TOK = re.compile(r"(?:[^\W\d_]|_|«)[\w'»]*(?:\.(?:[^\W\d_]|_|«)[\w'»]*)*|→|←|↔|∀|∃|∈|∉|⊆|∪|∩|≤|≥|≠|≈|±|·|λ|Π|Σ|×|→|=>|↦")


def sig_tokens(csig):
    """Token multiset of a canon sig: dotted idents contribute both the full
    token and its last segment (so `rsum` matches `...V1.rsum`)."""
    toks = set()
    for t in TOK.findall(csig):
        toks.add(t)
        if '.' in t:
            toks.add(t.split('.')[-1])
    return toks
