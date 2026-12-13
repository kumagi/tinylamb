#!/usr/bin/env python3
"""Alpha-canonicalize Lean signatures: rename bound variables to b0,b1,... by binding order.

Shared by build_lemma_index.py (index side) and lemma_search.py (query side),
so both must apply identical normalization.
"""
import re

IDENT = r"(?:[^\W\d_]|_|«)[\w'»]*"
IDENT_RE = re.compile(IDENT)
FREE_B_RE = re.compile(r"^b\d+$")
UNIV_RE = re.compile(r"^u_\d+$")
CHAR_LIT_RE = re.compile(r"'(?:\\.|[^'\\])'")


def _scan_string(s, i):
    """Given s[i] == '"', return index just past the closing quote (or len(s))."""
    j = i + 1
    n = len(s)
    while j < n:
        c = s[j]
        if c == '\\':
            j += 2
            continue
        if c == '"':
            return j + 1
        j += 1
    return n


def _is_ident_char(c):
    return c.isalnum() or c in "_'»"


def _scan_char_lit(s, i):
    """If s[i:] starts a Lean char literal (not a prime on an ident), return end index, else -1."""
    if s[i] != "'":
        return -1
    if i > 0 and _is_ident_char(s[i - 1]):
        return -1
    m = CHAR_LIT_RE.match(s, i)
    return m.end() if m else -1


def matching_close(s, i):
    """i points at an opener ( [ { — return index of matching closer."""
    depth = 0
    j = i
    n = len(s)
    while j < n:
        c = s[j]
        if c == '"':
            j = _scan_string(s, j)
            continue
        if c == "'":
            end = _scan_char_lit(s, j)
            if end > 0:
                j = end
                continue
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
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if c == '"':
            i = _scan_string(s, i)
            continue
        if c == "'":
            end = _scan_char_lit(s, i)
            if end > 0:
                i = end
                continue
        if c in '([{':
            depth += 1
        elif c in ')]}':
            depth -= 1
        elif depth == 0 and c in seps:
            return i
        i += 1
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


def _split_literals(s):
    """Yield (is_literal, segment) spans, splitting out Lean string and char literals."""
    i = 0
    n = len(s)
    start = 0
    while i < n:
        c = s[i]
        if c == '"':
            if i > start:
                yield False, s[start:i]
            end = _scan_string(s, i)
            yield True, s[i:end]
            i = end
            start = i
            continue
        if c == "'":
            end = _scan_char_lit(s, i)
            if end > 0:
                if i > start:
                    yield False, s[start:i]
                yield True, s[i:end]
                i = end
                start = i
                continue
        i += 1
    if start < n:
        yield False, s[start:]


def _pre_norm_code(s):
    s = s.replace('↦', '=>')
    for a, b in _ASCII:
        s = s.replace(a, b)
    s = re.sub(r'\bforall\b', '∀', s)
    s = re.sub(r'\bexists\b', '∃', s)
    return s


def pre_norm(s):
    """Fold common ASCII spellings into the unicode forms ppExpr emits, skipping literals."""
    return ''.join(seg if is_lit else _pre_norm_code(seg) for is_lit, seg in _split_literals(s))


def _find_outside_literals(s, ch):
    """Return sorted indices where `ch` appears outside string/char literals."""
    positions = []
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if c == '"':
            i = _scan_string(s, i)
            continue
        if c == "'":
            end = _scan_char_lit(s, i)
            if end > 0:
                i = end
                continue
        if c == ch:
            positions.append(i)
        i += 1
    return positions


def _smallest_hole_group(s):
    """Return (i, j) of the smallest bracketed span containing '·' outside literals, else None."""
    best = None
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if c == '"':
            i = _scan_string(s, i)
            continue
        if c == "'":
            end = _scan_char_lit(s, i)
            if end > 0:
                i = end
                continue
        if c in '([{':
            j = matching_close(s, i)
            if j > 0:
                inner = s[i + 1:j]
                if _find_outside_literals(inner, '·') and (best is None or j - i < best[1] - best[0]):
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
        hole_pos = _find_outside_literals(inner, '·')
        names = [f'«h{k}»' for k in range(len(hole_pos))]
        pieces = []
        prev = 0
        for k, pos in enumerate(hole_pos):
            pieces.append(inner[prev:pos])
            pieces.append(names[k])
            prev = pos + 1
        pieces.append(inner[prev:])
        new_inner = ''.join(pieces)
        s = s[:i + 1] + f'fun {" ".join(names)} => {new_inner}' + s[j:]


def _fun_atoms(s, j):
    """Parse binder atoms after `fun` starting at j; return (atoms, pos_of_arrow_or_-1)."""
    atoms = []
    n = len(s)
    while j < n:
        while j < n and s[j].isspace():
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
        if s[i] == '"':
            end = _scan_string(s, i)
            out.append(s[i:end])
            i = end
            continue
        if s[i] == "'":
            end = _scan_char_lit(s, i)
            if end > 0:
                out.append(s[i:end])
                i = end
                continue
        if (s.startswith('fun', i) and (i == 0 or not (s[i - 1].isalnum() or s[i - 1] in "_'»"))
                and i + 3 < n and (s[i + 3].isspace() or s[i + 3] in '([{')):
            atoms, arrow = _fun_atoms(s, i + 3)
            if arrow > 0 and len(atoms) >= 1:
                pieces = []
                for a in atoms:
                    if a[0] in '([{':
                        inner = a[1:-1]
                        kk = split_top(inner, ':')
                        if kk > 0:
                            names = re.findall(IDENT, inner[:kk])
                            if len(names) > 1:
                                tail = inner[kk:]
                                for nm in names:
                                    pieces.append(f'{a[0]}{nm} {tail.strip()}{a[-1]}')
                                continue
                    pieces.append(a)
                if len(pieces) >= 2:
                    out.append(''.join(f'fun {p} => ' for p in pieces))
                    i = arrow + 2
                    continue
        out.append(s[i])
        i += 1
    return ''.join(out)


def _lookup_scope(scopes, name):
    for frame in reversed(scopes):
        if name in frame:
            return frame[name]
    return None


def _is_binder_follower(s, pos):
    """Return True if s[pos:] (after a bracketed `(x : T)`) continues a binder."""
    n = len(s)
    while pos < n and s[pos].isspace():
        pos += 1
    if pos >= n:
        return False
    if s.startswith('=>', pos):
        return True
    return s[pos] in '→×,({['


def _parse_bracket_binder(inner):
    """If `inner` is `<ident>+ : <type>`, return (names_part, type_part, names), else None."""
    k = split_top(inner, ':')
    if k <= 0:
        return None
    names_part = inner[:k]
    toks = IDENT_RE.findall(names_part)
    stripped = IDENT_RE.sub('', names_part).replace(',', '').strip()
    if toks and stripped == '':
        return names_part, inner[k + 1:], toks
    return None


def _is_fun_pattern(inner):
    """True if `inner` of `fun (...)` is a tuple/var pattern of idents, commas, parens."""
    toks = IDENT_RE.findall(inner)
    if not toks:
        return False
    stripped = IDENT_RE.sub('', inner)
    return all(ch in '(), \t\n\r' for ch in stripped)


def _walk_canon(s, scopes, state, collect_free):
    """Single-pass lexical-scope walker for alpha-canonicalization.

    When collect_free is True, records free `bN` occurrences in state['free_b']
    and returns ''. When collect_free is False, returns the alpha-renamed text.
    """
    out = []
    i = 0
    n = len(s)
    in_binder_head = False
    binder_kw = None  # '∀' | '∃' | 'fun' | None

    def alloc(nm):
        if collect_free:
            return nm
        c = state['counter']
        free_b = state['free_b']
        while f'b{c}' in free_b:
            c += 1
        cn = f'b{c}'
        state['counter'] = c + 1
        return cn

    def bind(nm, cn):
        if nm != '_':
            scopes[-1][nm] = cn

    def rename_names_span(span, mapping_list):
        """Replace each IDENT occurrence in `span` in order with `mapping_list`."""
        idx = [0]

        def repl(m):
            cn = mapping_list[idx[0]]
            idx[0] += 1
            return cn

        return IDENT_RE.sub(repl, span)

    while i < n:
        c = s[i]

        # Skip string literals verbatim (with backslash escapes).
        if c == '"':
            end = _scan_string(s, i)
            if not collect_free:
                out.append(s[i:end])
            i = end
            continue

        # Skip char literals verbatim (not prime suffixes on identifiers).
        if c == "'":
            end = _scan_char_lit(s, i)
            if end > 0:
                if not collect_free:
                    out.append(s[i:end])
                i = end
                continue

        # End of binder head.
        if in_binder_head:
            if binder_kw == 'fun' and s.startswith('=>', i):
                in_binder_head = False
                binder_kw = None
                if not collect_free:
                    out.append('=>')
                i += 2
                continue
            if binder_kw in ('∀', '∃') and c == ',':
                in_binder_head = False
                binder_kw = None
                if not collect_free:
                    out.append(',')
                i += 1
                continue

        # Bracketed group: either a binder `(x : T)` / `fun (x, y)` or a nested scope.
        if c in '([{':
            j = matching_close(s, i)
            if j > i:
                inner = s[i + 1:j]
                parsed = _parse_bracket_binder(inner)
                if parsed is not None and (in_binder_head or _is_binder_follower(s, j + 1)):
                    names_part, type_part, toks = parsed
                    # Evaluate binder type in the outer scope BEFORE binding toks,
                    # walking type_part once per binder variable so inner binders
                    # inside type_part advance the counter identically to ungrouped
                    # binder spellings `(x : T) (y : T)`.
                    bound = []
                    for nm in toks:
                        scopes.append({})
                        walked_type = _walk_canon(type_part, scopes, state, collect_free)
                        scopes.pop()
                        cn = alloc(nm)
                        bound.append((nm, cn, walked_type))
                    for nm, cn, _ in bound:
                        bind(nm, cn)
                    if not collect_free:
                        if len(bound) > 1:
                            # Split grouped binders `(x y : T)` -> `(b0 : T) (b1 : T)`
                            # so grouped and ungrouped binder spellings canonicalize identically.
                            out.append(' '.join(f'{c}{cn} :{wt}{s[j]}' for _, cn, wt in bound))
                        else:
                            _, cn, wt = bound[0]
                            out.append(c)
                            out.append(rename_names_span(names_part, [cn]))
                            out.append(':')
                            out.append(wt)
                            out.append(s[j])
                    i = j + 1
                    continue
                if in_binder_head and binder_kw == 'fun' and c == '(' and _is_fun_pattern(inner):
                    toks = IDENT_RE.findall(inner)
                    cns = [alloc(nm) for nm in toks]
                    for nm, cn in zip(toks, cns):
                        bind(nm, cn)
                    if not collect_free:
                        out.append(c)
                        out.append(rename_names_span(inner, cns))
                        out.append(s[j])
                    i = j + 1
                    continue
                # Ordinary nested expression: bindings introduced inside do not escape.
                scopes.append({})
                walked_inner = _walk_canon(inner, scopes, state, collect_free)
                scopes.pop()
                if not collect_free:
                    out.append(c)
                    out.append(walked_inner)
                    out.append(s[j])
                i = j + 1
                continue

        # Quantifier / lambda keywords.
        if c in ('∀', '∃', 'λ'):
            in_binder_head = True
            binder_kw = 'fun' if c == 'λ' else c
            if not collect_free:
                out.append(c)
            i += 1
            continue

        if (s.startswith('fun', i)
                and (i == 0 or not (_is_ident_char(s[i - 1]) or s[i - 1] == '.'))):
            kw_end = i + 4 if (i + 3 < n and s[i + 3] == "'") else i + 3
            if kw_end < n and (s[kw_end].isspace() or s[kw_end] in '([{'):
                in_binder_head = True
                binder_kw = 'fun'
                if not collect_free:
                    out.append(s[i:kw_end])
                i = kw_end
                continue

        # Unbracketed binder names inside a binder head (`∀ x y : T,`, `∃ x ∈ s,`, `fun x y =>`).
        if in_binder_head and not c.isspace():
            m = IDENT_RE.match(s, i)
            if m:
                start_names = i
                toks = []
                p = i
                while p < n:
                    ws = p
                    while ws < n and s[ws].isspace():
                        ws += 1
                    mm = IDENT_RE.match(s, ws)
                    if mm:
                        toks.append(mm.group(0))
                        p = mm.end()
                    else:
                        break
                names_span = s[start_names:p]
                q = p
                while q < n and s[q].isspace():
                    q += 1
                # Optional `: T` or `∈ S` before `,` (or `=>` for `fun`) evaluated in outer scope.
                if q < n and s[q] in (':', '∈'):
                    sep_ch = s[q]
                    rest = s[q + 1:]
                    if binder_kw == 'fun':
                        # find top-level `=>`
                        end_rel = -1
                        depth = 0
                        r = 0
                        rn = len(rest)
                        while r < rn:
                            rc = rest[r]
                            if rc == '"':
                                r = _scan_string(rest, r)
                                continue
                            if rc == "'":
                                ce = _scan_char_lit(rest, r)
                                if ce > 0:
                                    r = ce
                                    continue
                            if rc in '([{':
                                depth += 1
                            elif rc in ')]}':
                                depth -= 1
                            elif depth == 0 and rest.startswith('=>', r):
                                end_rel = r
                                break
                            r += 1
                    else:
                        end_rel = split_top(rest, ',')
                    if end_rel >= 0:
                        type_part = rest[:end_rel]
                        walked_type = _walk_canon(type_part, scopes, state, collect_free)
                        cns = [alloc(nm) for nm in toks]
                        for nm, cn in zip(toks, cns):
                            bind(nm, cn)
                        if not collect_free:
                            out.append(rename_names_span(names_span, cns))
                            out.append(s[p:q + 1])
                            out.append(walked_type)
                        i = q + 1 + end_rel
                        continue
                cns = [alloc(nm) for nm in toks]
                for nm, cn in zip(toks, cns):
                    bind(nm, cn)
                if not collect_free:
                    out.append(rename_names_span(names_span, cns))
                i = p
                continue

        # Ordinary identifier occurrence.
        m = IDENT_RE.match(s, i)
        if m:
            tok = m.group(0)
            preceded_by_dot = i > 0 and s[i - 1] == '.'
            if not preceded_by_dot:
                bound = _lookup_scope(scopes, tok)
                if bound is not None:
                    if not collect_free:
                        out.append(bound)
                else:
                    if collect_free and FREE_B_RE.match(tok):
                        state['free_b'].add(tok)
                    if not collect_free:
                        out.append(tok)
            else:
                if not collect_free:
                    out.append(tok)
            i = m.end()
            continue

        if not collect_free:
            out.append(c)
        i += 1

    return '' if collect_free else ''.join(out)


def _collapse_ws(s):
    """Collapse whitespace runs outside string/char literals and trim outer whitespace."""
    out = []
    pending_space = False
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if c == '"':
            if pending_space and out:
                out.append(' ')
            pending_space = False
            end = _scan_string(s, i)
            out.append(s[i:end])
            i = end
            continue
        if c == "'":
            end = _scan_char_lit(s, i)
            if end > 0:
                if pending_space and out:
                    out.append(' ')
                pending_space = False
                out.append(s[i:end])
                i = end
                continue
        if c.isspace():
            if out:
                pending_space = True
            i += 1
            continue
        if pending_space:
            out.append(' ')
            pending_space = False
        out.append(c)
        i += 1
    return ''.join(out)


def _norm_universes(s):
    """Alpha-canonicalize universe params `u_N` by order of first appearance, skipping literals."""
    seen = {}
    out = []
    i = 0
    n = len(s)
    while i < n:
        c = s[i]
        if c == '"':
            end = _scan_string(s, i)
            out.append(s[i:end])
            i = end
            continue
        if c == "'":
            end = _scan_char_lit(s, i)
            if end > 0:
                out.append(s[i:end])
                i = end
                continue
        m = IDENT_RE.match(s, i)
        if m:
            tok = m.group(0)
            preceded_by_dot = i > 0 and s[i - 1] == '.'
            if not preceded_by_dot and UNIV_RE.match(tok):
                canon_u = seen.get(tok)
                if canon_u is None:
                    canon_u = f'u_{len(seen) + 1}'
                    seen[tok] = canon_u
                out.append(canon_u)
            else:
                out.append(tok)
            i = m.end()
            continue
        out.append(c)
        i += 1
    return ''.join(out)


def canon(sig):
    sig = pre_norm(sig)
    sig = expand_holes(sig)
    state = {'free_b': set(), 'counter': 0}
    _walk_canon(sig, [{}], state, collect_free=True)
    out = _walk_canon(sig, [{}], state, collect_free=False)
    out = split_fun_binders(out)
    out = _collapse_ws(out)
    # universe params print as u_1, u_2, ... per declaration; alpha-normalize by first use.
    out = _norm_universes(out)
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
