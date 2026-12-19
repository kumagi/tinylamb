#!/usr/bin/env python3
"""Generate 5-series (TinyLamb Local, TinyLamb S3, DuckDB, ClickHouse, Lakeserve)
3x4 Speed & Storage Size plots across 12 suites up to SF=300."""

import argparse
import json
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.ticker import NullLocator

ENGINES = (
    ("tinylamb", "TinyLamb (Local)", "#2563eb", "o-"),
    ("tinylamb_s3", "TinyLamb (S3)", "#7c3aed", "v-"),
    ("duckdb", "DuckDB 2.0", "#f59e0b", "s--"),
    ("clickhouse", "ClickHouse 26.10", "#dc2626", "^:"),
    ("lakeserve", "Lakeserve 0.2", "#059669", "D-."),
)

SHORT_LABELS = {
    "tinylamb": "TL",
    "tinylamb_s3": "S3",
    "duckdb": "DD",
    "clickhouse": "CH",
    "lakeserve": "LS",
}

SCALABLE = {
    "tpch": "TPC-H (22Q)",
    "tpcds": "TPC-DS (99Q)",
    "clickbench": "ClickBench (43Q, 100K–300M)",
    "job": "JOB / IMDb (5Q)",
    "stats_ceb": "STATS-CEB (5Q)",
    "h2o": "H2O GroupBy (6Q)",
    "ldbc_snb": "LDBC-SNB (5Q)",
    "bigbench": "BigBench (5Q)",
}

FIXED = {
    "costbench": "CostBench (Mixed)",
    "pbench": "Snowflake BI (PBench 4Q)",
    "iceberg_sql": "Iceberg SQL (v2 Del 4Q)",
    "public_bi": "Public BI (MLB_11 6Q)",
}

SCALE_TAGS = ("sf0_1", "sf0_3", "sf1", "sf3", "sf10", "sf30", "sf100", "sf300")


def sf_num(tag: str) -> float:
    return float(tag.removeprefix("sf").replace("_", "."))


def fmt_val(x, size: bool) -> str:
    if x is None or not math.isfinite(x):
        return "N/A"
    if not size:
        return f"{x * 1000:.1f}ms" if x < 1 else f"{x:.2f}s"
    if x >= 1024**3:
        return f"{x / 1024**3:.2f} GiB"
    if x >= 1024**2:
        return f"{x / 1024**2:.1f} MiB"
    return f"{x / 1024:.1f} KiB"


def load_case(results_dir: Path, suite: str, scale: str, engine: str):
    path = results_dir / f"{suite}-{scale}-{engine}.json"
    if not path.is_file():
        return None
    data = json.loads(path.read_text())
    records = data.get("results", [])
    if suite == "costbench":
        selected = [r for r in records if r.get("query") == "mixed round"]
    elif suite == "pbench":
        selected = [r for r in records if not str(r.get("query", "")).startswith("EXPLAIN ")]
    else:
        selected = records
    ok = [r for r in selected if r.get("status") == "ok" and r.get("median_ms") is not None and math.isfinite(r["median_ms"])]
    total_q = len(selected)
    ok_q = len(ok)
    sum_s = math.fsum(r["median_ms"] for r in ok) / 1000.0 if ok else None
    return {
        "total_q": total_q,
        "ok_q": ok_q,
        "complete": (total_q > 0 and ok_q == total_q and "error" not in data),
        "sum_s": sum_s,
        "storage_bytes": data.get("storage_bytes"),
        "rustfs": data.get("rustfs"),
    }


def collect_summary(results_dir: Path):
    summary = {
        "host": "Thunder (Ryzen 9 9950X3D, /mnt/sandbox)",
        "threads": 32,
        "memory_gib": 24,
        "sfs": [sf_num(t) for t in SCALE_TAGS],
        "scalable": {},
        "fixed": {},
    }
    for suite in SCALABLE:
        points = []
        for tag in SCALE_TAGS:
            pt = {"sf": sf_num(tag), "scale": tag, "engines": {}}
            for eng, *_ in ENGINES:
                info = load_case(results_dir, suite, tag, eng)
                if info is not None:
                    pt["engines"][eng] = info
            points.append(pt)
        summary["scalable"][suite] = points
    for suite in FIXED:
        pt = {"scale": "fixed", "engines": {}}
        for eng, *_ in ENGINES:
            info = load_case(results_dir, suite, "fixed", eng)
            if info is not None:
                pt["engines"][eng] = info
        summary["fixed"][suite] = pt
    return summary


def ratio_line(eng_map: dict, size: bool) -> str:
    base_info = eng_map.get("tinylamb")
    if not base_info:
        return ""
    base = base_info["storage_bytes"] if size else (base_info["sum_s"] if base_info["complete"] else None)
    if not base or base <= 0:
        return ""
    parts = []
    for key in ("tinylamb_s3", "duckdb", "clickhouse", "lakeserve"):
        info = eng_map.get(key)
        if not info:
            continue
        val = info["storage_bytes"] if size else (info["sum_s"] if info["complete"] else None)
        if val and val > 0:
            parts.append(f"{val / base:.2f}× {SHORT_LABELS[key]}")
    return " | ".join(parts)


def plot(summary: dict, out_path: Path, *, size: bool = False):
    plt.rcParams.update({
        "font.size": 8.5,
        "axes.titlesize": 10.5,
        "axes.titleweight": "bold",
        "axes.grid": True,
        "grid.alpha": 0.25,
        "grid.linestyle": "--",
        "axes.spines.top": False,
        "axes.spines.right": False,
    })
    fig, axes = plt.subplots(3, 4, figsize=(23, 14.2))
    metric = "Storage Size" if size else "Query Latency"
    sub_desc = "logical bytes on /mnt/sandbox (or RustFS S3)" if size else "sum of per-query medians, 1 warmup + 3 runs"
    fig.suptitle(
        f"TinyLamb (Local & S3) vs DuckDB vs ClickHouse vs Lakeserve — 32T / 24 GiB (/mnt/sandbox)\n"
        f"{metric} Across 12 Suites up to SF=300 ({sub_desc}, lower is better)",
        fontsize=13.5,
        fontweight="bold",
        y=0.985,
    )
    sfs = summary["sfs"]
    tick_labels = [f"{sf:g}" for sf in sfs]

    for idx, (suite, title) in enumerate(SCALABLE.items()):
        ax = axes[idx // 4, idx % 4]
        points = summary["scalable"][suite]
        by_sf = {p["sf"]: p["engines"] for p in points}
        has_any = False
        for key, label, color, style in ENGINES:
            xs, ys = [], []
            partial_xs, partial_ys = [], []
            for sf in sfs:
                info = by_sf.get(sf, {}).get(key)
                if not info:
                    xs.append(sf)
                    ys.append(math.nan)
                    continue
                if size:
                    v = info.get("storage_bytes")
                    if v and v > 0:
                        xs.append(sf)
                        ys.append(v / (1024**2))
                        has_any = True
                    else:
                        xs.append(sf)
                        ys.append(math.nan)
                else:
                    v = info.get("sum_s")
                    if info.get("complete") and v and v > 0:
                        xs.append(sf)
                        ys.append(v)
                        has_any = True
                    else:
                        xs.append(sf)
                        ys.append(math.nan)
                        if v and v > 0 and info.get("ok_q", 0) > 0:
                            partial_xs.append(sf)
                            partial_ys.append(v)
                            has_any = True
            lw = 2.2 if key in ("tinylamb", "tinylamb_s3") else 1.7
            ax.plot(xs, ys, style, color=color, linewidth=lw, markersize=5.2, label=label)
            if partial_xs:
                ax.plot(partial_xs, partial_ys, style[0], color=color, markerfacecolor="white",
                        markeredgewidth=1.6, markersize=6.5)

        ax.set(
            xscale="log",
            yscale="log",
            title=title,
            xlabel="Rows Scale (0.1=100K…300=300M)" if suite == "clickbench" else "Scale Factor (SF)",
        )
        ax.set_xticks(sfs, tick_labels, fontsize=8)
        ax.xaxis.set_minor_locator(NullLocator())
        if not has_any:
            ax.set_ylim(1, 10)
            ax.text(0.5, 0.55, "N/A", transform=ax.transAxes, ha="center")
        if idx % 4 == 0:
            ax.set_ylabel("Storage Size (MiB, log)" if size else "Total Latency (s, log)")

        # Annotation at highest available SF for TinyLamb Local
        last_sf = None
        for sf in reversed(sfs):
            tl = by_sf.get(sf, {}).get("tinylamb")
            if tl and ((size and tl.get("storage_bytes")) or (not size and tl.get("complete"))):
                last_sf = sf
                break
        if last_sf is not None:
            emap = by_sf[last_sf]
            tl_val = emap["tinylamb"]["storage_bytes"] if size else emap["tinylamb"]["sum_s"]
            note = f"SF {last_sf:g}  TL {fmt_val(tl_val, size)}"
            rel = ratio_line(emap, size)
            if rel:
                note += f"\n{rel}"
            ax.text(
                0.03, 0.96, note, transform=ax.transAxes, ha="left", va="top", fontsize=7.6,
                bbox=dict(boxstyle="round,pad=.25", facecolor="#f8fafc", edgecolor="#cbd5e1"),
            )
        if idx == 0:
            ax.legend(loc="lower right", frameon=True, fontsize=7.8)

    bar_labels = ["TL\nLocal", "TL\nS3", "DuckDB", "Click\nHouse", "Lake\nserve"]
    for idx, (suite, title) in enumerate(FIXED.items()):
        ax = axes[2, idx]
        emap = summary["fixed"][suite]["engines"]
        raw = []
        for key, *_ in ENGINES:
            info = emap.get(key)
            if not info:
                raw.append(None)
            elif size:
                raw.append(info.get("storage_bytes"))
            else:
                raw.append(info.get("sum_s") if info.get("complete") else None)
        unit, factor = "s", 1.0
        if size:
            mx = max((v or 0) for v in raw)
            if mx >= 1024**2:
                unit, factor = "MiB", float(1024**2)
            else:
                unit, factor = "KiB", 1024.0
        heights = [(v or 0) / factor for v in raw]
        bars = ax.bar(bar_labels, heights, color=[c for _, _, c, _ in ENGINES], width=0.62)
        mx_h = max(heights) or 1.0
        ax.set_ylim(0, mx_h * 1.38)
        ax.tick_params(axis="x", labelsize=7.8)
        for bar, v in zip(bars, raw):
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                bar.get_height() + mx_h * 0.025,
                fmt_val(v, size),
                ha="center",
                va="bottom",
                fontsize=7.3,
                fontweight="bold",
            )
        ax.set_title(f"{title} [Fixed]")
        if idx == 0:
            ax.set_ylabel(f"Storage Size ({unit})" if size else "Total Latency (s)")
        rel = ratio_line(emap, size)
        if rel:
            ax.text(
                0.5, 0.96, rel, transform=ax.transAxes, ha="center", va="top", fontsize=7.3,
                bbox=dict(boxstyle="round,pad=.25", facecolor="#f0fdf4", edgecolor="#86efac"),
            )

    if not size:
        fig.text(
            0.5, 0.008,
            "Solid markers = all suite queries passed; hollow markers = partial pass only. "
            "All storage, fixtures, spill & RustFS S3 data pinned to /mnt/sandbox.",
            ha="center", fontsize=8.2,
        )
    plt.tight_layout(rect=[0, 0.02 if not size else 0, 1, 0.945])
    fig.savefig(out_path, dpi=160, facecolor="white")
    plt.close(fig)


def main():
    p = argparse.ArgumentParser()
    p.add_argument("results_dir", type=Path)
    p.add_argument("out_dir", type=Path)
    a = p.parse_args()
    a.out_dir.mkdir(parents=True, exist_ok=True)
    summary = collect_summary(a.results_dir)
    (a.out_dir / "summary_12suites_5db_sf300.json").write_text(json.dumps(summary, indent=2) + "\n")
    plot(summary, a.out_dir / "thunder_12suites_5db_sf300_speed.png", size=False)
    plot(summary, a.out_dir / "thunder_12suites_5db_sf300_size.png", size=True)
    print("Wrote plots & summary to", a.out_dir)


if __name__ == "__main__":
    main()
