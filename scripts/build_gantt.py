#!/usr/bin/env python3
"""Distributed clean-build timeline viewer (single self-contained HTML).

Runs a clean distributed build through the distcomp coordinator and renders a
Gantt chart: X = elapsed time, Y = bands for CPU core / distcomp slots on
both machines plus link, archive, and other tasks. Bars show individual
build tasks; the chart makes per-file cost and slot idle/bottleneck periods
visible.

Data sources:
  * <build>/.ninja_log      -> exact start/end ms of every ninja edge
  * distcomp --trace JSONL  -> machine + core-slot attribution per compile

Usage:
  python3 scripts/build_gantt.py                      # clean dist build + HTML
  python3 scripts/build_gantt.py --no-build           # re-render from last run
  python3 scripts/build_gantt.py --build-dir build-x --jobs 16 --out gantt.html
"""

import argparse
import html
import json
import os
import shlex
import shutil
import socket
import statistics
import subprocess
import sys
import time
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
DISTCOMP_DIR = REPO / "tools" / "distcomp"
COORD_SRC = DISTCOMP_DIR / "distcomp_coord.cpp"
LAUNCHER_SRC = DISTCOMP_DIR / "distcomp.cpp"
WORKER_SRC = DISTCOMP_DIR / "distcomp_worker.cpp"
COORD_PROTO = DISTCOMP_DIR / "protocol.hpp"  # included by all distcomp binaries
COORD_BIN = DISTCOMP_DIR / "distcomp_coord"
LAUNCHER = DISTCOMP_DIR / "distcomp"
WORKER_BIN = DISTCOMP_DIR / "distcomp_worker"

LINK_ROW_CAP = 12      # max rows for the link band (then stack on min-end row)
ARCHIVE_ROW_CAP = 6


def log(msg: str) -> None:
    print(f"[gantt] {msg}", flush=True)


# ---------------------------------------------------------------------------
# toolchain / cluster plumbing
# ---------------------------------------------------------------------------

def _ensure_distcomp_binary(src: Path, binary: Path) -> None:
    if not src.exists():
        if not binary.exists():
            raise SystemExit(f"distcomp source missing: {src}")
        return
    platform_dir = REPO / "common" / "platform"
    process_src = platform_dir / "process.cpp"
    dependencies = [src, COORD_PROTO, process_src, platform_dir / "process.hpp",
                    platform_dir / "os.hpp", platform_dir / "socket.hpp"]
    if src == WORKER_SRC:
        dependencies.append(src.parent / "job_cache.hpp")
    source_mtime = max(path.stat().st_mtime for path in dependencies if path.exists())
    if binary.exists() and binary.stat().st_mtime >= source_mtime:
        return
    log(f"building {binary} ...")
    last_err: Exception | None = None
    for cxx in ("clang++", "g++"):
        if shutil.which(cxx):
            try:
                subprocess.check_call(
                    [cxx, "-O2", "-std=c++20", "-pthread", f"-I{REPO}",
                     str(src), str(process_src), "-o", str(binary)])
                return
            except (subprocess.CalledProcessError, OSError) as exc:
                log(f"failed to build {binary} with {cxx}: {exc}; trying next compiler")
                last_err = exc
    if last_err is not None:
        raise SystemExit(f"failed to build {binary} with available C++ compilers: {last_err}")
    raise SystemExit(f"no C++ compiler found to build {binary}")


def ensure_coord_binary() -> None:
    # Rebuild coordinator, launcher, and worker whenever any source or
    # protocol.hpp changes so all three binaries stay in sync.
    _ensure_distcomp_binary(COORD_SRC, COORD_BIN)
    _ensure_distcomp_binary(LAUNCHER_SRC, LAUNCHER)
    _ensure_distcomp_binary(WORKER_SRC, WORKER_BIN)


def probe_remote(ip: str, port: int) -> bool:
    try:
        with socket.create_connection((ip, port), timeout=2.0):
            return True
    except OSError:
        return False


def remote_head(ip: str) -> str | None:
    """HEAD of the repo checkout on the remote node (None if unreachable)."""
    try:
        out = subprocess.run(
            ["ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=4", ip,
             f"git -C {shlex.quote(str(REPO))} rev-parse HEAD 2>/dev/null"],
            capture_output=True, text=True, timeout=15,
        )
        # Do not mask failures with `|| true`: an empty result would make the
        # caller's `if rh and lh and rh != lh` guard silently skip the drift
        # warning when ssh fails or the remote path does not exist.
        if out.returncode != 0:
            return None
        return out.stdout.strip() or None
    except (OSError, subprocess.TimeoutExpired):
        return None


def local_head() -> str:
    try:
        return subprocess.run(["git", "-C", str(REPO), "rev-parse", "HEAD"],
                              capture_output=True, text=True).stdout.strip()
    except OSError:
        return ""


def sync_src(ip: str) -> None:
    log(f"rsync-ing source tree to {ip} ...")
    subprocess.check_call([
        "rsync", "-az",
        "--exclude=build*/", "--exclude=.agents/", "--exclude=.git/",
        f"{REPO}/", f"{ip}:{REPO}/",
    ])


def ensure_configured(build_dir: Path, reconfigure: list[str]) -> None:
    cache = build_dir / "CMakeCache.txt"
    if not cache.exists():
        cmd = ["cmake", "-S", str(REPO), "-B", str(build_dir), "-G", "Ninja"] + reconfigure
        log("configuring: " + " ".join(cmd))
        subprocess.check_call(cmd)
        return
    text = cache.read_text(errors="replace")
    if "tools/distcomp/distcomp" not in text:
        log(f"reconfiguring {build_dir} to use the distcomp launcher ...")
        subprocess.check_call(
            ["cmake", "-S", str(REPO), "-B", str(build_dir)] + reconfigure
        )


def clean_build_dir(build_dir: Path) -> None:
    log("cleaning build outputs ...")
    subprocess.check_call(["cmake", "--build", str(build_dir), "--target", "clean"],
                          stdout=subprocess.DEVNULL)
    (build_dir / ".ninja_log").unlink(missing_ok=True)


# ---------------------------------------------------------------------------
# parsing
# ---------------------------------------------------------------------------

def parse_ninja_log(path: Path) -> list[dict]:
    edges = []
    if not path.exists():
        return edges
    for line in path.read_text(errors="replace").splitlines():
        # Ninja writes a `# ninja log vN` header, but its presence/count is a
        # version detail; skip any header lines rather than blindly dropping
        # the first edge when the header is absent or different.
        if line.startswith("#"):
            continue
        f = line.split("\t")
        if len(f) < 4:
            continue
        try:
            start, end = int(f[0]), int(f[1])
        except ValueError:
            continue
        out = f[3].split(" ")[0]  # ninja may join multi-output edges with ' '
        edges.append({"out": out, "start": start, "end": end})
    return edges


def parse_trace(path: Path) -> tuple[dict, dict]:
    hdr, jobs = {}, {}
    if not path.exists():
        return hdr, jobs
    for line in path.read_text(errors="replace").splitlines():
        try:
            d = json.loads(line)
        except json.JSONDecodeError:
            continue  # torn final line after kill, etc.
        if d.get("ev") == "hdr":
            hdr = d
        elif d.get("ev") == "job":
            key = os.path.normpath(os.path.join(d.get("cwd", ""), d.get("out", "")))
            jobs[key] = d  # later entry wins (retry after fallback, etc.)
    return hdr, jobs


def classify(out: str) -> str:
    base = out.rsplit("/", 1)[-1]
    if out.endswith(".o"):
        return "compile"
    if out.endswith(".a"):
        return "archive"
    if "." not in base:
        return "link"
    return "other"


def short_label(out: str) -> str:
    base = out.rsplit("/", 1)[-1]
    parent = out.rsplit("/", 2)[-2] if out.count("/") else ""
    if parent.startswith((".", "CMakeFiles")) or parent.endswith(".dir"):
        parent = ""
    return (f"{parent}/{base}" if parent else base)[:60]


# ---------------------------------------------------------------------------
# timeline assembly
# ---------------------------------------------------------------------------

# Row bands:
#   "cores-local"  one row per distcomp local slot            (compiles)
#   "cores-remote" one row per distcomp remote slot           (compiles)
#   "link"         local link steps, greedily stacked
#   "archive"      local static-library archives, greedily stacked
#   "other"        single lane for instantaneous cmake/custom steps
class Bands:
    def __init__(self, host: str, remote_name: str):
        self.rows = []  # [{"g": band_id, "label": str}]; band heads have head=True
        self.bands = []  # [{"id": n, "title": str, "kind": str, "m": "local|remote"}]
        self.host, self.remote_name = host, remote_name
        self.row_end = {}

    def new_band(self, title: str, kind: str, m: str) -> int:
        self.bands.append({"id": len(self.bands), "title": title, "kind": kind, "m": m})
        band = len(self.bands) - 1
        self.rows.append({"g": band, "label": "", "head": True})
        return band

    def add_row(self, band: int, label: str) -> int:
        self.rows.append({"g": band, "label": label})
        idx = len(self.rows) - 1
        self.row_end[idx] = -1
        return idx

    def first_row(self, band: int, prefix: str, n: int) -> int:
        start = len(self.rows)
        for i in range(n):
            self.add_row(band, f"{prefix}{i:02d}")
        return start

    def band_rows(self, band: int) -> list[int]:
        return [i for i, r in enumerate(self.rows)
                if r["g"] == band and not r.get("head")]

    def greedy(self, band: int, cap: int, prefix: str, t0: int, t1: int) -> int:
        """Earliest free row in band; grow band up to cap; else min-end row."""
        rows = self.band_rows(band)
        for r in rows:
            if self.row_end[r] <= t0:
                self.row_end[r] = t1
                return r
        if len(rows) < cap:
            r = self.add_row(band, f"{prefix}{len(rows):02d}")
            self.row_end[r] = t1
            return r
        r = min(rows, key=lambda x: self.row_end[x])
        self.row_end[r] = max(self.row_end[r], t1)
        return r


def assemble(edges: list[dict], hdr: dict, jobs: dict, build_dir: Path,
             local_cap: int, remote_cap: int, host: str, remote_name: str):
    B = Bands(host, remote_name)
    b_core_l = B.new_band(f"{host} — CPU cores (distcomp slots)", "cores", "local")
    r_core_l = B.first_row(b_core_l, f"{host} #", max(local_cap, 1))
    b_core_r = B.new_band(f"{remote_name} — CPU cores (distcomp slots)", "cores", "remote")
    r_core_r = B.first_row(b_core_r, f"{remote_name} #", max(remote_cap, 1))
    slot_to_row_l = {i: r_core_l + i for i in range(local_cap)}
    slot_to_row_r = {i: r_core_r + i for i in range(remote_cap)}

    tasks, unplaced, matched = [], [], []
    for e in edges:
        abs_out = e["out"] if os.path.isabs(e["out"]) else str(build_dir / e["out"])
        abs_out = os.path.normpath(abs_out)
        kind = classify(e["out"])
        t = {"t0": e["start"], "t1": max(e["end"], e["start"] + 1), "kind": kind,
             "out": e["out"], "label": short_label(e["out"]), "bytes": None,
             "exit": None, "note": None, "ws": None, "es": e["start"]}
        t["dur"] = t["t1"] - t["t0"]
        tj = jobs.get(abs_out)
        if kind == "compile" and tj:
            t["exit"] = tj.get("exit")
            t["note"] = tj.get("note")
            if tj.get("o_bytes"):
                t["bytes"] = tj["o_bytes"]
            mach = tj.get("mach")
            slot = tj.get("slot", -1)
            if mach == "remote" and slot in slot_to_row_r:
                t["r"] = slot_to_row_r[slot]
                tasks.append(t)
                matched.append((t, tj))
                continue
            if mach == "local" and slot in slot_to_row_l:
                t["r"] = slot_to_row_l[slot]
                tasks.append(t)
                matched.append((t, tj))
                continue
            t["note"] = (t["note"] or "") + " local(unslotted)"
        elif kind == "compile":
            t["note"] = "no trace entry"
        unplaced.append(t)

    # The trace carries epoch-us timestamps while .ninja_log is relative-ms from
    # ninja's start; estimate that origin from local slotted jobs (whose socket
    # close coincides with the ninja edge ending), then re-render each bar as the
    # REAL slot occupancy [acq, release] and expose the queue wait separately.
    # Remote-only samples cannot calibrate this origin because the remote
    # machine's epoch clock may differ from the local machine's.
    if matched:
        local_samples = [tj["end_us"] - t["t1"] * 1000 for t, tj in matched
                         if tj.get("mach") == "local" and "end_us" in tj]
        if local_samples:
            off_us = int(statistics.median(local_samples))
            for t, tj in matched:
                if "acq_us" not in tj or "end_us" not in tj:
                    continue
                occ0 = (tj["acq_us"] - off_us) // 1000
                occ1 = (tj["end_us"] - off_us) // 1000
                t["t0"] = max(0, min(occ0, t["t1"] - 1))
                t["t1"] = max(t["t0"] + 1, min(occ1, t["t1"] + 250))
                t["dur"] = t["t1"] - t["t0"]
                if t["t0"] - t["es"] > 30:
                    t["ws"] = t["es"]  # queue-wait lead-in, drawn faint

    # links / archives / misc run on the local machine outside distcomp slots
    b_link = B.new_band(f"{host} — link (mold, outside distcomp slots)", "link", "local")
    b_arch = B.new_band(f"{host} — static archives", "archive", "local")
    b_other = B.new_band(f"{host} — cmake / POST_BUILD steps", "other", "local")
    unplaced.sort(key=lambda t: t["t0"])
    prefix = {b_link: f"{host} L", b_arch: f"{host} A", b_other: ""}
    for t in unplaced:
        if t["kind"] == "link":
            t["r"] = B.greedy(b_link, LINK_ROW_CAP, prefix[b_link], t["t0"], t["t1"])
        elif t["kind"] == "archive":
            t["r"] = B.greedy(b_arch, ARCHIVE_ROW_CAP, prefix[b_arch], t["t0"], t["t1"])
        else:
            if not B.band_rows(b_other):
                B.add_row(b_other, "misc")
            t["r"] = B.band_rows(b_other)[0]
            B.row_end[t["r"]] = max(B.row_end[t["r"]], t["t1"])
        tasks.append(t)

    total_ms = max([t["t1"] for t in tasks], default=0)

    # utilization of the compile-slot pools (the "詰まり" signal)
    buckets = 400
    bw = max(1.0, total_ms / buckets)
    util = {"bucket_ms": bw, "local": [], "remote": []}
    cap_of = {"local": local_cap, "remote": remote_cap}
    for m in ("local", "remote"):
        core0 = r_core_l if m == "local" else r_core_r
        spans = sorted(
            (t["t0"], t["t1"]) for t in tasks
            if t["kind"] == "compile" and core0 <= t["r"] < core0 + cap_of[m]
        )
        ends, out_list, j = [], [], 0
        for c in range(buckets):
            mid = (c + 0.5) * bw
            while j < len(spans) and spans[j][0] <= mid:
                ends.append(spans[j][1])
                j += 1
            ends = [e for e in ends if e > mid]
            out_list.append(min(len(ends), cap_of[m]))
        util[m] = out_list

    busy = {"local": 0.0, "remote": 0.0, "link": 0.0, "archive": 0.0, "other": 0.0}
    for t in tasks:
        band = B.rows[t["r"]]["g"]
        bk = B.bands[band]["kind"]
        if bk == "cores":
            busy[B.bands[band]["m"]] += t["dur"] / 1000.0
        else:
            busy[bk] += t["dur"] / 1000.0
    return B.bands, B.rows, tasks, total_ms, util, cap_of, busy


# ---------------------------------------------------------------------------
# HTML rendering
# ---------------------------------------------------------------------------

TEMPLATE = r"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>__TITLE__</title>
<style>
 body{background:#0f172a;color:#e2e8f0;font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace;margin:0}
 header{padding:10px 16px;border-bottom:1px solid #1e293b}
 h1{font-size:15px;margin:0 0 6px} h2{font-size:13px;color:#94a3b8;margin:14px 0 4px}
 .stats{display:flex;flex-wrap:wrap;gap:4px 22px}
 .stats div b{color:#7dd3fc;font-weight:600}
 .legend{display:flex;flex-wrap:wrap;gap:14px;margin-top:8px;align-items:center}
 .sw{display:inline-block;width:10px;height:10px;border-radius:2px;margin-right:5px;vertical-align:-1px}
 .hint{color:#64748b}
 label{cursor:pointer}
 #chartwrap{position:relative;margin:6px 16px 0}
 canvas{display:block;width:100%;cursor:crosshair}
 #tip{position:absolute;display:none;background:#020617f2;border:1px solid #334155;border-radius:6px;
      padding:7px 9px;pointer-events:none;white-space:pre;z-index:10;max-width:720px;font-size:12px;
      box-shadow:0 4px 16px #0008}
 section{margin:0 16px 28px}
 table{border-collapse:collapse}
 td,th{padding:1px 14px 1px 0;text-align:right;font-size:12px}
 th{color:#94a3b8;font-weight:500}
 td.l,th.l{text-align:left}
 .warn{color:#fbbf24}
</style></head><body>
<header>
 <h1>__TITLE__</h1>
 <div class="stats">__STATS__</div>
 <div class="legend">__LEGEND__</div>
</header>
<div id="chartwrap">
 <canvas id="util"></canvas>
 <canvas id="main"></canvas>
 <div id="tip"></div>
</div>
<section>
 __TOPSEC__
 __GAPSEC__
</section>
<script>
const D = __DATA__;
const LEFT=210, PADT=24, PADB=8, UTILH=110;
const RH=Math.max(10, Math.min(18, Math.floor(940/Math.max(1,D.rows.length))));
let v0=0, v1=D.meta.total*1.0;
{const hm=location.hash.match(/^#(\d+(?:\.\d+)?)-(\d+(?:\.\d+)?)$/); if(hm){v0=+hm[1]; v1=Math.max(v0+50,+hm[2]);}}
const mainC=document.getElementById('main'), utilC=document.getElementById('util'), tip=document.getElementById('tip');
function ctx(c,h){const d=devicePixelRatio||1; c.width=Math.max(1,c.clientWidth*d); c.height=h*d; c.style.height=h+'px';
 const g=c.getContext('2d'); g.setTransform(d,0,0,d,0,0); return g;}
const KIND={compile_local:'#fb923c',compile_remote:'#22d3ee',link:'#a78bfa',archive:'#4ade80',other:'#64748b',pass:'#4ade80',fail:'#ef4444',skip:'#64748b'};
function bandKind(t){return D.bands[D.rows[t.r].g].kind;}
function tcolor(t){if(document.getElementById('heat').checked){
  const h=Math.max(0,1-Math.log10(Math.max(t.dur,10))/Math.log10(Math.max(D.meta.maxdur,20)));
  return `hsl(${Math.round(120*h)},85%,55%)`;}
 if(KIND[t.kind])return KIND[t.kind];
 const bk=bandKind(t);
 return KIND[bk==='cores'?('compile_'+D.bands[D.rows[t.r].g].m):bk] || KIND.other;}
function fmt(ms){const s=ms/1000; return s>=60?`${Math.floor(s/60)}:${(s%60).toFixed(1).padStart(4,'0')}`:`${s.toFixed(1)}s`;}
function niceStep(span,target){const raw=span/target,pow=Math.pow(10,Math.floor(Math.log10(raw)));
 for(const m of[1,2,5,10]) if(m*pow>=raw) return m*pow; return 10*pow;}
function X(t,inner){return LEFT+(t-v0)/(v1-v0)*inner;}
let hover=null;                                   // task under the cursor (highlighted)
{const hh=location.hash.match(/^#hover-(\d+)$/); if(hh){hover=D.tasks[+hh[1]]||null;}} // debug deep-link
function bright(c){const n=parseInt(c.slice(1),16);
 const mix=v=>Math.round(v+(255-v)*0.6);
 return `rgb(${mix(n>>16)},${mix(n>>8&255)},${mix(n&255)})`;}

const DPR=devicePixelRatio||1;
function sx(x){return Math.round(x*DPR)/DPR;}          // device-pixel snap
function sxf(x){return Math.floor(x*DPR)/DPR;}         // snap left edge down
function sxc(x){return Math.ceil(x*DPR)/DPR;}          // snap right edge up

function draw(){
 const W=mainC.clientWidth, inner=W-LEFT-12, H=PADT+D.rows.length*RH+PADB;
 const g=ctx(mainC,H);
 g.fillStyle='#0f172a'; g.fillRect(0,0,W,H);
 const step=niceStep(v1-v0,Math.max(4,inner/90));
 g.font='10px ui-monospace,monospace';
 for(let t=Math.ceil(v0/step)*step;t<=v1;t+=step){
  const x=sx(X(t,inner))+0.5/DPR;
  g.strokeStyle='#1e293b'; g.beginPath(); g.moveTo(x,PADT); g.lineTo(x,PADT+D.rows.length*RH); g.stroke();
  g.fillStyle='#94a3b8'; g.textAlign='center'; g.textBaseline='bottom'; g.fillText(fmt(t),x,PADT-3);
 }
 D.rows.forEach((r,i)=>{
  const y=PADT+i*RH;
  if(r.head){
   const yy=sx(y);
   g.fillStyle='#18233c'; g.fillRect(0,yy,W,RH-1);
   g.strokeStyle='#64748b'; g.beginPath(); g.moveTo(0,yy+0.5/DPR); g.lineTo(W,yy+0.5/DPR); g.stroke();
   g.fillStyle='#e2e8f0'; g.font='bold 10px ui-monospace,monospace';
   g.textAlign='left'; g.textBaseline='middle';
   g.fillText(D.bands[r.g].title,6,yy+RH/2);
   g.font='10px ui-monospace,monospace';
   return;
  }
  g.fillStyle=i%2?'#111c30':'#0d1728'; g.fillRect(0,y,W,RH-1);
  g.fillStyle='#7f93a8'; g.textAlign='left'; g.textBaseline='middle';
  g.fillText(r.label,14,y+RH/2);
 });
 // task bars, clipped to the plot area, edges snapped to whole device pixels
 g.save();
 g.beginPath(); g.rect(sxf(LEFT),PADT,W-sxf(LEFT),D.rows.length*RH); g.clip();
 const tail=D.meta.total*0.9;
 for(const t of D.tasks){
  if((t.ws!=null?t.ws:t.t0)>v1||t.t1<v0) continue;
  const y=PADT+t.r*RH;
  let x0=sxf(X(t.t0,inner)), x1=sxc(X(t.t1,inner));
  if(x1<=x0) x1=x0+1/DPR;
  if(t.ws!=null&&t.ws<t.t0){const xw=sxf(X(t.ws,inner));
   g.fillStyle=tcolor(t); g.globalAlpha=0.16; g.fillRect(xw,y,Math.max(1/DPR,x0-xw),RH-2); g.globalAlpha=1;}
  g.fillStyle=tcolor(t);
  g.globalAlpha=D.bands[D.rows[t.r].g].kind==='other'?0.6:0.92;
  g.fillRect(x0,y,x1-x0,RH-2);
  g.globalAlpha=1;
  if(t.t1>=tail&&t.kind==='compile'){g.strokeStyle='#ef4444';g.lineWidth=1;g.strokeRect(x0+0.5/DPR,y+0.5/DPR,x1-x0-1/DPR,RH-3);}
  if(x1-x0>90){g.fillStyle='#0f172a';g.textAlign='left';g.textBaseline='middle';g.fillText(t.label,x0+3,y+RH/2);}
 }
 if(hover){ // hovered bar re-drawn on top: brightened fill + white outline
  const t=hover, y=PADT+t.r*RH;
  let x0=sxf(X(t.t0,inner)), x1=sxc(X(t.t1,inner)); if(x1<=x0)x1=x0+1/DPR;
  let col=tcolor(t); if(col[0]==='#')col=bright(col);
  g.fillStyle=col; g.fillRect(x0,y,x1-x0,RH-2);
  g.strokeStyle='#f8fafc'; g.lineWidth=1.5; g.strokeRect(x0,y+0.5,Math.max(1/DPR,x1-x0),RH-3);
  if(x1-x0>90){g.fillStyle='#0f172a';g.textAlign='left';g.textBaseline='middle';g.fillText(t.label,x0+3,y+RH/2);}
 }
 g.restore();
}
function drawUtil(){
 const W=utilC.clientWidth, inner=W-LEFT-12;
 const g=ctx(utilC,UTILH);
 g.fillStyle='#0f172a'; g.fillRect(0,0,W,UTILH);
 const base=UTILH-14.5, plotH=UTILH-34;
 g.strokeStyle='#1e293b'; g.beginPath(); g.moveTo(LEFT,base+0.5); g.lineTo(W-12,base+0.5); g.stroke();
 g.fillStyle='#94a3b8'; g.font='10px ui-monospace,monospace'; g.textAlign='left'; g.textBaseline='top';
 g.fillText(`${D.meta.util_label||'compiles in flight / slot capacity'}  (${D.meta.host}:${D.caps.local}  ${D.meta.remoteName}:${D.caps.remote})`,6,2);
 for(const[m,color]of[['remote','#22d3ee'],['local','#fb923c']]){
  const u=D.util[m], cap=Math.max(D.caps[m],1), bw=LEFT+inner;
  const bx=i=>LEFT+Math.min(i*D.util.bucket_ms*inner/D.meta.total,inner);
  const by=i=>base-Math.min(u[i]/cap,1)*plotH;
  // step (histogram) path — no slanted interpolation artifacts
  g.beginPath(); g.moveTo(LEFT,base);
  u.forEach((a,i)=>{const x0=bx(i),x1=i+1<u.length?bx(i+1):bw,y=by(i); g.lineTo(x0,y); g.lineTo(x1,y);});
  g.lineTo(bw,base); g.closePath();
  g.globalAlpha=0.30; g.fillStyle=color; g.fill(); g.globalAlpha=1;
  g.beginPath();
  u.forEach((a,i)=>{const x0=bx(i),x1=i+1<u.length?bx(i+1):bw,y=by(i);
   i?g.lineTo(x0,y):g.moveTo(x0,y); g.lineTo(x1,y);});
  g.strokeStyle=color; g.lineWidth=1.2; g.stroke();
 }
}
function render(){draw();drawUtil();}
document.getElementById('heat').addEventListener('change',render);

let drag=null;
mainC.addEventListener('wheel',e=>{e.preventDefault();
 const inner=mainC.clientWidth-LEFT-12;
 const f=Math.min(1,Math.max(0,(e.clientX-mainC.getBoundingClientRect().left-LEFT)/inner));
 const tc=v0+f*(v1-v0), k=e.deltaY>0?1.25:0.8;
 v0=tc-(tc-v0)*k; v1=tc+(v1-tc)*k;
 if(v1-v0<100){const c=(v0+v1)/2; v0=c-50; v1=c+50;}
 if(v0<0){v1-=v0;v0=0;}
 render();},{passive:false});
mainC.addEventListener('mousedown',e=>{drag={x:e.clientX,v0,v1};});
window.addEventListener('mouseup',()=>drag=null);
window.addEventListener('mousemove',e=>{ if(!drag)return;
 const inner=mainC.clientWidth-LEFT-12;
 const dt=(drag.x-e.clientX)/inner*(drag.v1-drag.v0);
 v0=Math.max(0,drag.v0+dt); v1=v0+(drag.v1-drag.v0); render();});
mainC.addEventListener('dblclick',()=>{v0=0;v1=D.meta.total;render();});
mainC.addEventListener('mousemove',e=>{
 if(drag){tip.style.display='none';return;}
 const rect=mainC.getBoundingClientRect(), inner=rect.width-LEFT-12;
 const t=v0+(e.clientX-rect.left-LEFT)/inner*(v1-v0);
 const r=Math.floor((e.clientY-rect.top-PADT)/RH);
 const hit=D.tasks.find(x=>x.r===r&&t>=x.t0&&t<=x.t1+0.5)||null;
 if(hit!==hover){hover=hit;render();}
 if(!hit){tip.style.display='none';return;}
 const row=D.rows[r], band=D.bands[row.g];
 tip.textContent=`${hit.out}\n`+
  `kind: ${hit.kind}   band: ${band.title}\n`+
  `start: ${fmt(hit.t0)}  end: ${fmt(hit.t1)}  duration: ${fmt(hit.dur)}\n`+
  (hit.ws!=null?`queue wait: ${fmt(hit.t0-hit.ws)} (starved for a free slot)\n`:'')+
  (hit.bytes?`object: ${(hit.bytes/1048576).toFixed(1)} MiB\n`:'')+
  (hit.exit!=null?`exit: ${hit.exit}\n`:'')+
  (hit.note?`note: ${hit.note}\n`:'');
 tip.style.display='block';
 const pw=document.getElementById('chartwrap').getBoundingClientRect();
 let x=e.clientX-pw.left+14, y=e.clientY-pw.top+10;
 if(x+tip.offsetWidth>pw.width-8) x=e.clientX-pw.left-tip.offsetWidth-10;
 tip.style.left=x+'px'; tip.style.top=y+'px';});
mainC.addEventListener('mouseleave',()=>{tip.style.display='none'; if(hover){hover=null;render();}});
window.addEventListener('resize',render);
render();
</script></body></html>
"""


def fmt_s(ms) -> str:
    return f"{ms / 1000:.2f}s"


def render_html(bands, rows, tasks, total_ms, util, caps, busy, meta, out_path: Path) -> None:
    maxdur = max([t["dur"] for t in tasks], default=1)
    slots = {"local": caps["local"], "remote": caps["remote"]}
    upct = {m: (busy[m] / (slots[m] * total_ms / 1000.0) * 100 if slots[m] and total_ms else 0)
            for m in ("local", "remote")}

    n = lambda pred: sum(1 for t in tasks if pred(t))
    stats = [
        f"<div>build wall time <b>{fmt_s(total_ms)}</b></div>",
        f"<div>edges <b>{len(tasks)}</b> — compile <b>{n(lambda t: t['kind'] == 'compile')}</b> "
        f"(local <b>{n(lambda t: t['kind'] == 'compile' and bands[rows[t['r']]['g']]['m'] == 'local')}</b>"
        f"/remote <b>{n(lambda t: t['kind'] == 'compile' and bands[rows[t['r']]['g']]['m'] == 'remote')}</b>)"
        f", link <b>{n(lambda t: t['kind'] == 'link')}</b>, archive <b>{n(lambda t: t['kind'] == 'archive')}</b></div>",
        f"<div>{meta['host']} compile-slot util <b>{upct['local']:.1f}%</b> ({busy['local']:.0f} CPU-s)</div>",
        f"<div>{meta['remoteName']} compile-slot util <b>{upct['remote']:.1f}%</b> ({busy['remote']:.0f} CPU-s)</div>",
        f"<div>link <b>{busy['link']:.0f} CPU-s</b> · archive <b>{busy['archive']:.0f} CPU-s</b></div>",
    ]
    if meta.get("warn"):
        escaped = [html.escape(str(w)) for w in meta["warn"]]
        stats.append("<div class='warn'>⚠ " + " · ⚠ ".join(escaped) + "</div>")

    top = sorted(tasks, key=lambda t: -t["dur"])[:15]
    top15 = ["<table><tr><th>#</th><th class='l'>task</th><th>band/row</th><th>dur</th><th>start→end</th></tr>"]
    for i, t in enumerate(top, 1):
        row = rows[t["r"]]
        wait = (f" <span class='hint'>(+{fmt_s(t['t0'] - t['ws'])} queue)</span>"
                if t.get("ws") is not None else "")
        top15.append(
            f"<tr><td>{i}</td><td class='l'>{html.escape(str(t['out']))}</td>"
            f"<td>{html.escape(str(bands[row['g']]['title']))} · {html.escape(str(row['label']))}</td>"
            f"<td>{fmt_s(t['dur'])}{wait}</td><td>{fmt_s(t['t0'])} → {fmt_s(t['t1'])}</td></tr>"
        )
    top15.append("</table>")
    topsec = "<h2>Top 15 longest tasks</h2>\n" + "".join(top15)

    # idle windows: no compile in flight on either pool
    spans = sorted(
        (t["t0"], t["t1"]) for t in tasks
        if t["kind"] == "compile" and bands[rows[t["r"]]["g"]]["kind"] == "cores"
    )
    merged = []
    for a, b in spans:
        if merged and a <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], b)
        else:
            merged.append([a, b])
    gaps = []
    prev_end = 0
    for a, b in merged:
        if a - prev_end > 300:
            gaps.append((a - prev_end, prev_end, a))
        prev_end = max(prev_end, b)
    if total_ms - prev_end > 300:
        gaps.append((total_ms - prev_end, prev_end, total_ms))
    gaps.sort(reverse=True)
    gt = ["<table><tr><th>idle</th><th>from</th><th>to</th></tr>"]
    if gaps:
        for dur, a, b in gaps[:10]:
            gt.append(f"<tr><td>{fmt_s(dur)}</td><td>{fmt_s(a)}</td><td>{fmt_s(b)}</td></tr>")
    else:
        gt.append("<tr><td class='l' colspan='3'>no idle window &gt; 0.3s across the cluster "
                  "(per-core slack is visible in the chart)</td></tr>")
    gt.append("</table>")
    gapsec = "<h2>Idle windows (machine had zero compiles in flight)</h2>\n" + "".join(gt)

    legend = """
  <span><i class="sw" style="background:#fb923c"></i>local compile</span>
  <span><i class="sw" style="background:#22d3ee"></i>remote compile</span>
  <span><i class="sw" style="background:#a78bfa"></i>link</span>
  <span><i class="sw" style="background:#4ade80"></i>archive</span>
  <span><i class="sw" style="background:#64748b"></i>cmake/custom</span>
  <span><i class="sw" style="outline:1px solid #ef4444;width:8px;height:8px"></i> tail (&ge;90% of build)</span>
  <span><i class="sw" style="background:#fb923c33"></i> queue wait (starved for a slot)</span>
  <label><input type="checkbox" id="heat"> color by duration</label>
  <span class="hint">wheel=zoom &middot; drag=pan &middot; dbl-click=fit &middot; hover=detail &middot; URL #startMs-endMs=deep-link</span>
"""

    data = {
        "meta": {**meta, "total": total_ms, "maxdur": maxdur},
        "bands": bands,
        "rows": rows,
        "caps": slots,
        "util": util,
        "tasks": [{k: t.get(k) for k in ("r", "t0", "t1", "dur", "kind", "label",
                                         "out", "bytes", "exit", "note", "ws")}
                  for t in tasks],
    }
    out_html = (TEMPLATE
            .replace("__TITLE__", html.escape(meta["title"]))
            .replace("__STATS__", "\n".join(stats))
            .replace("__LEGEND__", legend)
            .replace("__TOPSEC__", topsec)
            .replace("__GAPSEC__", gapsec)
            .replace("__DATA__", json.dumps(data, separators=(",", ":")).replace("</", "<\\/")))
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(out_html)


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--build-dir", default="build-distcomp-bench",
                    help="build directory to use (default: build-distcomp-bench)")
    ap.add_argument("--jobs", type=int, help="ninja -j (default: sum of available local and remote slots)")
    ap.add_argument("--local-jobs", type=int, default=4, help="distcomp local slots")
    ap.add_argument("--remote-jobs", type=int, default=12, help="distcomp remote slots")
    ap.add_argument("--remote-ip", default="100.64.206.43")
    ap.add_argument("--remote-port", type=int, default=19876)
    ap.add_argument("--remote-name", default="EVO-X2", help="display name in the chart")
    ap.add_argument("--out", default=None, help="output HTML (default <build-dir>/gantt.html)")
    ap.add_argument("--no-clean", action="store_true", help="skip the clean step")
    ap.add_argument("--no-build", action="store_true",
                    help="do not build; render HTML from existing .ninja_log + trace")
    ap.add_argument("--sync-src", action="store_true",
                    help="rsync source tree to the remote before building "
                         "(the remote compiles files from ITS own checkout)")
    ap.add_argument("--target", action="append", default=[],
                    help="cmake --build target (repeatable)")
    args = ap.parse_args()

    build_dir = (REPO / args.build_dir).resolve()
    out_path = Path(args.out).resolve() if args.out else build_dir / "gantt.html"
    trace_path = build_dir / "distcomp_trace.jsonl"
    ninja_log = build_dir / ".ninja_log"
    host = socket.gethostname().split(".")[0] or "local"
    warns: list[str] = []
    remote_jobs = args.remote_jobs
    build_failed = False

    if not args.no_build:
        ensure_coord_binary()
        build_dir.mkdir(parents=True, exist_ok=True)

        remote_up = probe_remote(args.remote_ip, args.remote_port)
        remote_jobs = args.remote_jobs if remote_up else 0
        if not remote_up:
            warns.append(f"distcomp_worker unreachable at {args.remote_ip}:{args.remote_port}"
                         " — build ran LOCAL ONLY")
        elif not args.sync_src:
            lh, rh = local_head(), remote_head(args.remote_ip)
            if rh and lh and rh != lh:
                warns.append(f"{args.remote_name} checkout HEAD {rh[:8]} != local {lh[:8]}"
                             " — remote compiles used stale sources (consider --sync-src)")

        if args.sync_src and remote_up:
            sync_src(args.remote_ip)
        reconfigure = [
            "-DCMAKE_BUILD_TYPE=RelWithDebInfo",
            f"-DCMAKE_CXX_COMPILER_LAUNCHER={LAUNCHER}",
            f"-DCMAKE_C_COMPILER_LAUNCHER={LAUNCHER}",
        ]
        ensure_configured(build_dir, reconfigure)
        if not args.no_clean:
            clean_build_dir(build_dir)

        sock = f"/tmp/distcomp_gantt_{os.getpid()}.sock"
        if os.path.exists(sock):
            # A previous run with this PID may have crashed without cleaning
            # up; a stale socket makes probe.connect() fail forever.
            os.unlink(sock)
        if remote_jobs > 0 and not os.environ.get("DISTCOMP_TOKEN"):
            warns.append("DISTCOMP_TOKEN unset; falling back to local-only build")
            remote_jobs = 0
        with (build_dir / "distcomp_coord.log").open("w") as coord_log:
            coord = subprocess.Popen(
                [str(COORD_BIN), "--sock", sock,
                 "--remote-ip", args.remote_ip, "--remote-port", str(args.remote_port),
                 "--local-jobs", str(args.local_jobs), "--remote-jobs", str(remote_jobs),
                 "--trace", str(trace_path)],
                stdout=coord_log, stderr=subprocess.STDOUT,
            )
        try:
            for _ in range(100):
                if os.path.exists(sock):
                    try:
                        with socket.socket(socket.AF_UNIX) as probe:
                            probe.connect(sock)
                        break
                    except OSError:
                        pass
                time.sleep(0.1)
            else:
                sys.exit("distcomp_coord did not come up (see distcomp_coord.log)")

            env = dict(os.environ, DISTCOMP_SOCK=sock)
            jobs = args.jobs if args.jobs is not None else args.local_jobs + remote_jobs
            cmd = ["cmake", "--build", str(build_dir), "-j", str(jobs)]
            for t in args.target:
                cmd += ["--target", t]
            log(f"running: {' '.join(cmd)}")
            t0 = time.time()
            rc = subprocess.call(cmd, env=env, cwd=str(REPO))
            log(f"build finished rc={rc} in {time.time() - t0:.1f}s")
            time.sleep(0.3)
        finally:
            if coord.poll() is None:
                coord.terminate()
                try:
                    coord.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    coord.kill()
                    coord.wait()
            if os.path.exists(sock):
                os.unlink(sock)
        if rc != 0:
            warns.append(f"build exited with rc={rc}")
            build_failed = True

    edges = parse_ninja_log(ninja_log)
    if not edges:
        sys.exit(f"no usable {ninja_log} — run without --no-build first")
    hdr, jobs = parse_trace(trace_path)
    if not jobs:
        warns.append("no distcomp trace found — machine/slot placement is estimated")

    # A stale trace can carry a positive remote_cap from an earlier
    # distributed run; when this invocation ran local-only the remote band
    # must not claim capacity that did not participate.
    remote_cap = (hdr.get("remote_cap", args.remote_jobs)
                  if remote_jobs > 0 or args.no_build else 0)
    meta = {
        "title": f"distributed build timeline — {build_dir.name} — {time.strftime('%Y-%m-%d %H:%M')}",
        "host": host,
        "remoteName": args.remote_name,
        "remote": f"{args.remote_name}@{args.remote_ip}" if remote_cap else "offline",
        "warn": warns,
    }
    bands, rows, tasks, total_ms, util, caps, busy = assemble(
        edges, hdr, jobs, build_dir, args.local_jobs, remote_cap, host, args.remote_name
    )
    compiles = [edge for edge in edges if classify(edge["out"]) == "compile"]
    if compiles:
        longest = max(compiles, key=lambda edge: edge["end"] - edge["start"])
        longest_ms = longest["end"] - longest["start"]
        over_budget = sum(edge["end"] - edge["start"] > 20_000 for edge in compiles)
        log(f"{len(compiles)} compile steps, {over_budget} over 20s, "
            f"longest {longest_ms / 1000:.3f}s ({longest['out']})")
        if jobs:
            remote_count = sum(job.get("kind") == "compile" and job.get("mach") == "remote"
                               for job in jobs.values())
            log(f"{remote_count} compile steps ran on {args.remote_name}")
    render_html(bands, rows, tasks, total_ms, util, caps, busy, meta, out_path)
    log(f"wrote {out_path}")
    print(f"\n  open in a browser:  file://{out_path}\n")
    # A failed build still renders a (partial) chart for debugging, but the
    # exit code must not let a CI gate mistake it for a green build.
    return 1 if build_failed else 0


if __name__ == "__main__":
    sys.exit(main())
