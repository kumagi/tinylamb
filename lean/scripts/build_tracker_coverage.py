#!/usr/bin/env python3
"""Rebuild tracker coverage indexes from a fresh issue dump.

Usage:
  curl -sS "http://127.0.0.1:3000/api/issues?status=all&archived=all&limit=all" \\
      -o /tmp/all_issues.json
  python3 scripts/build_tracker_coverage.py [issues.json] [out_prefix]

Outputs (defaults shown):
  /tmp/pair_index_fresh.json    {"file.lean|name": [issue_idx,...]}
  /tmp/canon_issue_v2.json     {"canon_issue": {csig:[idx]}, "btoks": {csig:{tok:n}},
                                "trunc": [[csig, idx], ...]}

Note: declaration names may contain `?`/`!` (e.g. `min?_getD_le`, `get!_succ`);
the name patterns below must keep those characters or pair coverage silently
drops those decls. Locations may also mix `file:line — name` entries with bare
`file.lean` mentions; both are unioned into the pair index.
"""
import json, re, sys
from collections import defaultdict, Counter
from pathlib import Path

LEAN = str(Path(__file__).resolve().parent.parent)
sys.path.insert(0, LEAN + '/scripts')
from lemma_canon import canon, TOK

# ---- extraction helpers (ported from /tmp/lean_dedup4.py) ----
def norm_ws(s): return re.sub(r'\s+', ' ', s).strip()

KIND_RE = r'(?:theorem|lemma|def|abbrev|instance|axiom|opaque|example)'
MOD_RE = r'(?:(?:private|protected|noncomputable|scoped|local|partial)\s+)'

def strip_decl_head(s):
    s = s.strip()
    s = re.sub(r'^(?:' + MOD_RE + r')*' + KIND_RE + r'\s+', '', s)
    s = re.sub(r'^(?:NAME|[A-Za-z_«][A-Za-z0-9_\'»?!]*(?:\.[A-Za-z_«][A-Za-z0-9_\'»?!]*)*(?:\.\{[^}]*\})?)[ \t]*', '', s, count=1)
    s = re.sub(r'^\s*\.\{[^}]*\}[ \t]*', '', s)
    return s

def clean_sig(s):
    s = strip_decl_head(s)
    idx = s.find(':=')
    if idx >= 0:
        s = s[:idx]
    s = re.split(r'\b(where|termination_by|decreasing_by)\b', s)[0]
    return norm_ws(s)

PROOF_START = re.compile(r'^\s*(by\b|·|fun\b|match\b|induction\b|simp\b|rw\b|exact\b|intro\b|rcases\b|obtain\b|have\b|show\b|apply\b|constructor\b|refine\b|calc\b|next\b|case\b|all_goals|any_goals|repeat|first|try|done|admit|sorry|native_decide|decide\b|trivial|assumption)')

def looks_like_sig(t):
    if not t: return False
    if PROOF_START.match(t): return False
    if re.match(r'^(private\s+|protected\s+|noncomputable\s+|NAME\b|[A-Za-z_«])', t) and (':' in t or 'Prop' in t or 'Type' in t or 'Sort' in t or 'Bool' in t or 'Nat' in t or 'Int' in t):
        return True
    return False

def extract_issue_sigs(body):
    out = []
    blocks = re.findall(r'```(?:lean|Lean|text)?\s*\n(.*?)```', body, re.S)
    for b in blocks:
        lines = b.split('\n')
        acc = []
        for ln in lines:
            ls = ln.strip()
            if not ls:
                if acc: break
                continue
            if acc and (PROOF_START.match(ls) or ls.startswith(('--','/-','·'))):
                break
            acc.append(ls)
            if ':=' in ls or len(acc) >= 40:
                break
        t = ' '.join(acc).strip()
        if looks_like_sig(t):
            out.append(clean_sig(t))
    for m in re.finditer(r'`((?:private|protected|noncomputable)\s+' + KIND_RE + r'\s+[^`\n]+)`', body):
        out.append(clean_sig(m.group(1)))
    for m in re.finditer(r'`(NAME[^`\n]{10,})`', body):
        out.append(clean_sig(m.group(1)))
    seen = set(); res = []
    for s in out:
        if s and s not in seen:
            seen.add(s); res.append(s)
    return res

IDENT_RE = r"[A-Za-z_][\w'.?!]*"
IDENT_FULL = re.compile(r'^' + IDENT_RE + r'$')
NAME_CHAIN_RE = r'`?' + IDENT_RE + r'`?(?:[ \t]*[/,、・][ \t]*`?' + IDENT_RE + r'`?)*'

NAME_STOPWORDS = frozenset({
    'private', 'protected', 'noncomputable', 'scoped', 'local', 'partial',
    'theorem', 'theorems', 'lemma', 'lemmas', 'def', 'defs', 'abbrev', 'abbrevs',
    'instance', 'instances', 'axiom', 'axioms', 'opaque', 'example', 'examples',
    'helper', 'helpers', 'structure', 'inductive', 'class', 'namespace', 'section',
    'lean', 'proof', 'proofs', 'file', 'files', 'decl', 'decls',
    'declaration', 'declarations', 'definition', 'definitions',
    'function', 'functions', 'duplicate', 'duplicates', 'duplicated',
    'dedup', 'deduplicate', 'same', 'identical', 'multiple', 'several',
    'public', 'internal', 'common', 'shared', 'existing', 'new', 'old',
    'and', 'or', 'the', 'a', 'an', 'of', 'in', 'on', 'at', 'to', 'by',
    'for', 'from', 'with', 'across', 'between', 'within', 'into', 'is', 'are',
    'name', 'NAME',
})

BODY_EXTRA_STOPWORDS = NAME_STOPWORDS | frozenset({
    'fun', 'match', 'where', 'if', 'then', 'else', 'let', 'do', 'return',
    'simp', 'rw', 'exact', 'apply', 'intro', 'intros', 'rcases', 'obtain',
    'have', 'show', 'calc', 'omega', 'decide', 'native_decide', 'rfl',
    'trivial', 'assumption', 'constructor', 'refine', 'cases', 'induction',
    'sorry', 'admit', 'done', 'try', 'repeat', 'first', 'all_goals', 'any_goals',
    'Prop', 'Type', 'Sort', 'Nat', 'Int', 'Bool', 'String', 'List', 'Array',
    'Option', 'Unit', 'True', 'False', 'true', 'false', 'some', 'none',
    'nil', 'cons', 'Fin', 'BitVec', 'UInt64', 'Int64', 'Float', 'Char',
})

LOC_NAME = re.compile(
    r'`?([\w./-]+?\.lean):(\d+)`?[ \t]*'
    r'(?:'
    r'(?:[—–:]|[ \t]-[ \t])[ \t]*(' + NAME_CHAIN_RE + r')'
    r'|[(\（][ \t]*([^)\）\n]{1,160})[ \t]*[)\）]'
    r')'
)
LOC_BARE = re.compile(r'`([^`\n]+?\.lean)`')
PATH_LINE = re.compile(r'([\w./-]+\.lean):(\d+)')

KIND_PREFIX_STRIP = re.compile(
    r'^(?:(?:private|protected|noncomputable|scoped|local|partial|helper|'
    r'theorem|lemma|def|abbrev|instance|axiom|opaque)\s+)+'
)


def norm_path(p):
    p = p.strip().strip('`')
    # Strip absolute / home prefixes up to a `/lean/` directory or `TinylambOpt/`.
    m = re.search(r'(?:^|/)((?:lean/)+TinylambOpt/.*|TinylambOpt/.*)$', p)
    if m:
        p = m.group(1)
    p = re.sub(r'^(?:\./|lean/)+', '', p)
    return p


def _filter_names(candidates, stopwords=NAME_STOPWORDS):
    out = []
    for raw in candidates:
        for part in re.split(r'[,/、・&]', raw):
            n = part.strip().strip('`')
            n = KIND_PREFIX_STRIP.sub('', n).strip().strip('`')
            if IDENT_FULL.match(n) and n not in stopwords and n.lower() not in stopwords:
                out.append(n)
    return list(dict.fromkeys(out))


def title_names(title):
    names = []
    for m in re.finditer(
        r'(?:(?:private|protected|noncomputable)\s+)*'
        r'(?:(?:helper\s+)?(?:theorem|lemma|def|abbrev|instance|axiom)|helper)\s+('
        + NAME_CHAIN_RE + r')',
        title,
    ):
        names.append(m.group(1))
    for m in re.finditer(r'(?:補題|定理|宣言|定義)[ \t]*(' + NAME_CHAIN_RE + r')', title):
        names.append(m.group(1))
    for m in re.finditer(r'`([^`\n]+)`', title):
        span = m.group(1).strip()
        if '.lean' in span:
            continue
        if re.fullmatch(NAME_CHAIN_RE, span):
            names.append(span)
    for hm in re.finditer(r'(?:\(([^)]+)\)|（([^）]+)）)', title):
        grp = hm.group(1) or hm.group(2)
        if grp:
            names.append(grp)
    for m in re.finditer(r'(' + NAME_CHAIN_RE + r')[ \t]*が[ \t]*\d+[ \t]*ファイル', title):
        names.append(m.group(1))
    return _filter_names(names)


def extract_body_names(body):
    """Fallback name extraction from issue body when title yields no decl names."""
    names = []
    for m in re.finditer(
        r'(?:^|[\s`])(?:' + MOD_RE + r')*' + KIND_RE + r'\s+`?(' + IDENT_RE + r')`?',
        body,
    ):
        names.append(m.group(1))
    for m in re.finditer(r'(?:補題|定理|宣言|定義)[ \t]*(' + NAME_CHAIN_RE + r')', body):
        names.append(m.group(1))
    filtered = _filter_names(names)
    if filtered:
        return filtered
    # Last resort: backtick-quoted identifiers outside fenced code blocks.
    prose = re.sub(r'```.*?```', ' ', body, flags=re.S)
    backtick_cands = []
    for m in re.finditer(r'`(' + IDENT_RE + r')`', prose):
        tok = m.group(1)
        if len(tok) >= 3:
            backtick_cands.append(tok)
    return _filter_names(backtick_cands, stopwords=BODY_EXTRA_STOPWORDS)

DUP_TERM = re.compile(
    r'(重複|duplicat\w*|dedup\w*|repeatedly\s+re-?prov\w*|re-?prov\w*\s+privately|'
    r'\bidentical\b|同一.{0,12}(?:整理|統合|補題|定理|定義|証明)|再証明|二重定義)',
    re.I,
)
LEAN_DUP_TITLE = re.compile(r'\[lean\].*' + DUP_TERM.pattern, re.I)
LEAN_TITLE_HINT = re.compile(r'(\[lean\]|\.lean\b|\bTinylambOpt\b|\bLean\b)', re.I)
LEAN_BODY_EVIDENCE = re.compile(r'(\.lean\b|\bTinylambOpt\b)')
TRUNC_END = re.compile(r'(\.\.\.|…|[:(,→∀]|\(\s*$)')


def is_lean_dup_issue(issue: dict) -> bool:
    """Return True if an issue tracks duplicate Lean declarations/proofs.

    Matches both explicit `[lean]`-tagged titles and untagged titles that carry
    duplicate terminology alongside Lean evidence in the title, body (`.lean`
    paths or `TinylambOpt` references), or tags.
    """
    t = issue.get('title', '') or ''
    if LEAN_DUP_TITLE.search(t):
        return True
    if not DUP_TERM.search(t):
        return False
    body = issue.get('body', '') or ''
    if LEAN_TITLE_HINT.search(t) or LEAN_BODY_EVIDENCE.search(body):
        return True
    tags = issue.get('tags') or []
    return any(isinstance(tag, str) and tag.lower() == 'lean' for tag in tags)


def build_coverage(issues: list[dict]) -> tuple[dict, dict, int]:
    pair_index = defaultdict(set)
    canon_issue = defaultdict(set)
    btoks = {}
    trunc = []

    n_issues = 0
    for idx, i in enumerate(issues):
        if not is_lean_dup_issue(i):
            continue
        t = i.get('title', '') or ''
        n_issues += 1
        body = i.get('body', '') or ''
        # pairs: precise (file:line — name) hits, plus cross-product of every
        # mentioned file with title names for files not already paired.
        # (Bodies may mix `file:line — name` locations with bare `file.lean` ones;
        # an all-or-nothing fallback would drop the bare files.)
        pairs = set()
        for path, line, dash_names, paren_names in LOC_NAME.findall(body):
            raw_names = dash_names or paren_names
            if not raw_names:
                continue
            for name in _filter_names([raw_names]):
                pairs.add((norm_path(path), name))
        names = title_names(t)
        if not names:
            names = sorted({nm for _, nm in pairs}) or extract_body_names(body)
        mentioned = {norm_path(p) for p, l in PATH_LINE.findall(body)}
        mentioned |= {norm_path(p) for p in LOC_BARE.findall(body)}
        have = {fp for fp, _ in pairs}
        for path in mentioned - have:
            for nm in names:
                pairs.add((path, nm))
        for f, nm in pairs:
            pair_index[f'{f}|{nm}'].add(idx)
        # sigs
        for s in extract_issue_sigs(body):
            try:
                cs = canon(s)
            except Exception:
                continue
            if not cs or len(cs) > 4000:
                continue
            canon_issue[cs].add(idx)
            if cs not in btoks:
                c = Counter()
                for tk in TOK.findall(cs):
                    c[tk.split('.')[-1] if '.' in tk else tk] += 1
                btoks[cs] = dict(c)
            st = s.rstrip()
            is_trunc = (st.endswith('...') or st.endswith('…') or st.endswith(':')
                        or st.endswith('(') or st.endswith(',') or st.endswith('→'))
            if is_trunc:
                base = re.sub(r'(\.\.\.|…|[:(,→∀]|\(\s*)$', '', st).rstrip()
                if len(base) >= 40:
                    try:
                        tcs = canon(base)
                        if len(tcs) >= 40:
                            trunc.append([tcs, idx])
                    except Exception:
                        pass

    # convert sets -> sorted lists and sort keys for deterministic json
    pi_out = {k: sorted(pair_index[k]) for k in sorted(pair_index)}
    ci_out = {k: sorted(canon_issue[k]) for k in sorted(canon_issue)}
    btoks_out = {k: dict(sorted(btoks[k].items())) for k in sorted(btoks)}
    trunc_out = sorted(trunc)
    return pi_out, {'canon_issue': ci_out, 'trunc': trunc_out, 'btoks': btoks_out}, n_issues


def main(argv: list[str] | None = None) -> None:
    argv = sys.argv[1:] if argv is None else argv
    issues_json = argv[0] if len(argv) > 0 else '/tmp/all_issues.json'
    out_prefix = argv[1] if len(argv) > 1 else '/tmp'
    pair_out = out_prefix + '/pair_index_fresh.json'
    canon_out = out_prefix + '/canon_issue_v2.json'

    with open(issues_json) as f:
        issues = json.load(f)
    print('issues:', len(issues), file=sys.stderr)

    pi_out, canon_payload, n_issues = build_coverage(issues)

    with open(pair_out, 'w') as f:
        json.dump(pi_out, f, sort_keys=True)
    with open(canon_out, 'w') as f:
        json.dump(canon_payload, f, ensure_ascii=False, sort_keys=True)
    print(
        f"lean-dup issues: {n_issues} | pairs: {len(pi_out)} | "
        f"canon sigs: {len(canon_payload['canon_issue'])} | trunc: {len(canon_payload['trunc'])}",
        file=sys.stderr,
    )


if __name__ == '__main__':
    main()
