#!/usr/bin/env python3
"""Scan .lean files for duplicated declaration signatures across files.

theorem/lemma/axiom/opaque: group key = normalized (binders + type) signature.
def/abbrev/instance: group key = signature + normalized body (up to next decl).
"""
import os, re, sys, json
from collections import defaultdict

ROOT = sys.argv[1] if len(sys.argv) > 1 else '.'
OUT = sys.argv[2] if len(sys.argv) > 2 else '/tmp/decls_all.json'

MODS = r'(?:private|protected|noncomputable|scoped|local|partial)\s+'
KIND = r'(?:theorem|lemma|def|abbrev|instance|opaque|axiom)'
NAME = r'[A-Za-z_«][A-Za-z0-9_\'.»?!]*(?:\.[A-Za-z_«][A-Za-z0-9_\'».?!]*)*'
DECL_RE = re.compile(
    r'(?m)^[ \t]*(?:@\[[^\]\n]*\][ \t]*)*'
    r'(?P<mods>(?:' + MODS + r')*)'
    r'(?:'
    r'(?P<kind>' + KIND + r')[ \t]+(?P<name>' + NAME + r')'
    r'|(?P<anon_kind>instance)(?=[ \t]*[:(\[{])'
    r')'
)
NS_RE = re.compile(r'(?m)^[ \t]*namespace[ \t]+([A-Za-z_][\w.]*)')
OPEN_RE = re.compile(r'(?m)^[ \t]*open[ \t]+([^\n]+)')
VAR_RE = re.compile(r'(?m)^[ \t]*variable[ \t]+(.+)')

def mask_code(text):
    out = list(text)
    i, n = 0, len(text)
    while i < n:
        if text.startswith('--', i):
            j = text.find('\n', i)
            j = n if j < 0 else j
            for k in range(i, j): out[k] = ' '
            i = j
        elif text.startswith('/-', i):
            depth, j = 1, i + 2
            while j < n and depth:
                if text.startswith('/-', j): depth += 1; j += 2
                elif text.startswith('-/', j): depth -= 1; j += 2
                else: j += 1
            for k in range(i, min(j, n)):
                if text[k] != '\n': out[k] = ' '
            i = j
        elif text[i] == '"':
            j = i + 1
            while j < n:
                if text[j] == '\\': j += 2; continue
                if text[j] == '"': j += 1; break
                j += 1
            for k in range(i, min(j, n)):
                if text[k] != '\n': out[k] = ' '
            i = j
        elif text[i] == "'":
            m = re.match(r"'(?:\\.|[^\\'\n])'", text[i:])
            if m:
                for k in range(i, i + m.end()):
                    if text[k] != '\n': out[k] = ' '
                i += m.end()
            else:
                i += 1
        else:
            i += 1
    return ''.join(out)

def scan_sig(masked, start):
    depth = 0
    i = start
    n = len(masked)
    while i < n:
        c = masked[i]
        if c in '([{': depth += 1
        elif c in ')]}': depth -= 1
        elif depth == 0:
            if masked.startswith(':=', i):
                return masked[start:i], i + 2, ':='
            if c == '|' and (i + 1 >= n or masked[i+1] in ' \t\n'):
                return masked[start:i], i, '|'
            if c == '\n':
                j = i + 1
                while j < n and masked[j] in ' \t': j += 1
                if j < n and masked[j] == '\n':
                    return masked[start:i], i, 'eol'
        i += 1
    return masked[start:], n, 'eof'

def norm(s):
    return re.sub(r'\s+', ' ', s).strip()

def main():
    decls = []
    files_scanned = 0
    failed_files = []
    for dirpath, dirnames, filenames in os.walk(ROOT):
        if '.lake' in dirpath.split(os.sep): continue
        for fn in filenames:
            if not fn.endswith('.lean'): continue
            path = os.path.join(dirpath, fn)
            try:
                with open(path, encoding='utf-8') as f:
                    text = f.read()
            except Exception as exc:
                failed_files.append((path, str(exc)))
                print(f'ERROR: failed to read {path}: {exc}', file=sys.stderr)
                continue
            files_scanned += 1
            masked = mask_code(text)
            lines = masked.split('\n')
            offsets = []
            pos = 0
            for ln in lines:
                offsets.append(pos); pos += len(ln) + 1
            events = []
            for li, ln in enumerate(lines):
                m = re.match(r'^[ \t]*namespace[ \t]+([A-Za-z_][\w.]*)', ln)
                if m: events.append((li, 'ns+', m.group(1)))
                elif re.match(r'^[ \t]*section\b', ln): events.append((li, 'sec+', None))
                elif re.match(r'^[ \t]*mutual\b', ln): events.append((li, 'sec+', None))
                if re.match(r'^[ \t]*end\b', ln): events.append((li, 'ns-', None))
                m = re.match(r'^[ \t]*open[ \t]+(.+)', ln)
                if m: events.append((li, 'open', m.group(1).strip()))
            events.sort(key=lambda e: e[0])
            matches = list(DECL_RE.finditer(masked))
            ei = 0
            cur_ns = []
            opens = []
            for idx, m in enumerate(matches):
                line_no = masked.count('\n', 0, m.start())
                while ei < len(events) and events[ei][0] <= line_no:
                    _, k, a = events[ei]
                    if k == 'ns+': cur_ns.append(a)
                    elif k == 'sec+': cur_ns.append(None)
                    elif k == 'ns-':
                        # pop until a real namespace or empty; sections/mutuals pop one slot
                        if cur_ns: cur_ns.pop()
                    elif k == 'open': opens.append(a)
                    ei += 1
                kind = m.group('kind') or m.group('anon_kind')
                name = m.group('name') or f'<anonymous@{line_no + 1}>'
                mods = m.group('mods') or ''
                is_priv = 'private' in mods.split()
                sig, endpos, term = scan_sig(masked, m.end())
                if kind in ('axiom', 'opaque'):
                    nl = sig.find('\n')
                    if nl >= 0: sig = sig[:nl]
                # body for def-like decls and equation-style ('|') or unterminated ('eol') sigs
                body = ''
                if kind in ('def', 'abbrev', 'instance') or term in ('|', 'eol'):
                    nxt = matches[idx+1].start() if idx+1 < len(matches) else len(masked)
                    raw_body = masked[endpos:nxt]
                    # cut at next top-level structural keyword (inductive/structure/etc. not in KIND)
                    # before normalizing whitespace so (?m)^ matches line starts.
                    mcut = re.search(r'(?m)^(?:inductive|structure|class|example|notation|syntax|macro|elab|initialize|register_|set_option|end|namespace|section|open|variable|import|#|deriving)\b', raw_body)
                    if mcut: raw_body = raw_body[:mcut.start()]
                    body = norm(raw_body)[:6000]
                decls.append({
                    'file': os.path.relpath(path, ROOT),
                    'line': line_no + 1,
                    'kind': kind,
                    'name': name,
                    'private': is_priv,
                    'mods': mods.strip(),
                    'ns': '.'.join(x for x in cur_ns if x),
                    'sig': norm(sig),
                    'body': body,
                    'term': term,
                })
    with open(OUT, 'w', encoding='utf-8') as f:
        json.dump(decls, f, ensure_ascii=False)
    print(f'# files={files_scanned} decls={len(decls)} failed={len(failed_files)}', file=sys.stderr)
    if failed_files:
        sys.exit(1)

if __name__ == '__main__':
    main()
