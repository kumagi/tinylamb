#!/usr/bin/env python3
"""Merge fresh 32T/24GiB TinyLamb (v4) + DuckDB 2.0.0 + Lakeserve 0.2.0 across 12 suites and plot Speed & Size."""
import json
import os
import statistics
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as ticker

BASE = Path(os.environ.get("BENCH_BASE", str(Path.home() / "evo-bench-12suites")))
OUT_12 = BASE / "sf_scaling_12"
RES32 = Path(os.environ.get("LAKESERVE_BENCH_ROOT", str(Path.home() / "lakeserve-bench"))) / "results_32t"
PLOT_OUT = Path(os.environ.get("PLOT_OUT", str(Path(__file__).resolve().parent)))
V4_SUMMARY = os.environ.get("V4_SUMMARY_JSON")


def _load_v4_sizes() -> dict:
    if V4_SUMMARY:
        return json.loads(Path(V4_SUMMARY).read_text())
    candidates = [
        OUT_12 / "summary_12suites_sf_v4.json",
        Path(__file__).resolve().parent / "summary_12suites_tl_dd_ls_32t.json",
        Path(__file__).resolve().parent / "summary_12suites_tl_dd_ls_8t.json",
    ]
    for path in candidates:
        if path.exists():
            return json.loads(path.read_text())
    raise FileNotFoundError(
        "Missing TinyLamb+DuckDB on-disk size summary JSON; set V4_SUMMARY_JSON or provide "
        f"{candidates[0]}"
    )

SFS = [0.1, 0.3, 1.0, 3.0, 10.0, 30.0, 100.0]


def sf_tag(sf: float) -> str:
    s = str(int(sf)) if float(sf).is_integer() else str(sf)
    return "sf" + s.replace(".", "_")


def sf_label(sf: float) -> str:
    return str(int(sf)) if float(sf).is_integer() else str(sf)


def load_per_q_sum(path: Path) -> float | None:
    d = json.loads(path.read_text())
    if not d or any(v is None for v in d.values()):
        return None
    return sum(d.values()) / 1000.0


def main():
    v4_sizes = _load_v4_sizes()
    ls_cbi = json.loads((RES32 / "lakeserve/cloud_bi.json").read_text())
    tl_dd_cbi = json.loads((RES32 / "cloud_bi/measurements.json").read_text())

    ana_32t = {}
    for sf in SFS:
        tag = sf_tag(sf)
        rows = [json.loads(l) for l in (RES32 / "analytics" / f"{tag}.jsonl").read_text().splitlines() if l.strip()]
        by_eng = {"tinylamb": {}, "duckdb": {}}
        totals = {"tinylamb": {}, "duckdb": {}}
        oks = {"tinylamb": {}, "duckdb": {}}
        for r in rows:
            eng = r.get("engine")
            fam = r.get("family")
            if eng in by_eng and fam is not None:
                totals[eng][fam] = totals[eng].get(fam, 0) + 1
                if r.get("status") == "ok" and r.get("median_ms") is not None:
                    oks[eng][fam] = oks[eng].get(fam, 0) + 1
                    by_eng[eng][fam] = by_eng[eng].get(fam, 0.0) + r["median_ms"] / 1000.0
        for eng in ("tinylamb", "duckdb"):
            for fam, tot in totals[eng].items():
                if oks[eng].get(fam, 0) != tot:
                    by_eng[eng][fam] = None
        ana_32t[tag] = by_eng

    summary = {"sfs": SFS, "scalable": {}, "fixed": {}}

    for suite in ("tpch", "tpcds", "clickbench", "job", "stats_ceb", "h2o", "ldbc_snb", "bigbench"):
        pts = []
        size_by_sf = {float(p["sf"]): p for p in v4_sizes["scalable"][suite]}
        for sf in SFS:
            tag = sf_tag(sf)
            sp = size_by_sf[sf]
            if suite in ("tpch", "tpcds", "clickbench"):
                tl_s = load_per_q_sum(RES32 / "tinylamb" / suite / f"{tag}.json")
                dd_s = load_per_q_sum(RES32 / "duckdb" / suite / f"{tag}.json")
                ls_d = json.loads((RES32 / "lakeserve" / suite / f"{tag}.json").read_text())
                ls_s = ls_d["total_s"] if ls_d["ok"] == ls_d["total_q"] else None
                ls_bytes = ls_d["bytes"]
                ls_ok, ls_tq = ls_d["ok"], ls_d["total_q"]
                ls_errs = ls_d.get("errors")
            else:
                tl_s = ana_32t[tag]["tinylamb"].get(suite)
                dd_s = ana_32t[tag]["duckdb"].get(suite)
                ls_d = json.loads((RES32 / "lakeserve/analytics" / f"{tag}.json").read_text())[suite]
                ls_s = ls_d["total_s"] if ls_d["ok"] == ls_d["total_q"] else None
                ls_bytes = ls_d["bytes"]
                ls_ok, ls_tq = ls_d["ok"], ls_d["total_q"]
                ls_errs = ls_d.get("errors")
            rec = {
                "sf": sf,
                "tinylamb_s": tl_s,
                "duckdb_s": dd_s,
                "lakeserve_s": ls_s,
                "lakeserve_ok": ls_ok,
                "lakeserve_total_q": ls_tq,
                "tinylamb_bytes": sp["tinylamb_bytes"],
                "duckdb_bytes": sp["duckdb_bytes"],
                "lakeserve_bytes": ls_bytes,
            }
            if ls_errs:
                rec["lakeserve_errors"] = ls_errs
            pts.append(rec)
        summary["scalable"][suite] = pts

    def cbi_sum(eng: str, sname: str, mode: str) -> float | None:
        if tl_dd_cbi.get("complete") is False or tl_dd_cbi.get("error"):
            return None
        matching = [
            r for r in tl_dd_cbi.get("records", [])
            if r["suite"] == sname and r["mode"] == mode and r["engine"] == eng
        ]
        if not matching or any("error" in r or not r.get("ms") for r in matching):
            return None
        return sum(statistics.median(r["ms"]) for r in matching) / 1000.0

    cbi_map = [
        ("CostBench (Mixed)", "CostBench", "mixed"),
        ("Snowflake BI (PBench 4Q)", "PBench", "SELECT"),
        ("Iceberg SQL (v2 Del 4Q)", "Iceberg SQL", "SELECT"),
        ("Public BI (MLB_11 6Q)", "Public BI", "SELECT"),
    ]
    for label, sname, mode in cbi_map:
        sp = v4_sizes["fixed"][label]
        ls_d = ls_cbi[label]
        complete_ls = (ls_d.get("ok") == ls_d.get("total_q")) if "ok" in ls_d and "total_q" in ls_d else True
        summary["fixed"][label] = {
            "tinylamb_s": cbi_sum("tinylamb", sname, mode),
            "duckdb_s": cbi_sum("duckdb", sname, mode),
            "lakeserve_s": ls_d["total_s"] if complete_ls else None,
            "tinylamb_bytes": sp["tinylamb_bytes"],
            "duckdb_bytes": sp["duckdb_bytes"],
            "lakeserve_bytes": ls_d["bytes"],
        }

    (PLOT_OUT / "summary_12suites_tl_dd_ls_32t.json").write_text(json.dumps(summary, indent=2))

    print("=== 32T/24GiB SPEED @SF=100 (TinyLamb vs DuckDB vs Lakeserve) ===")
    for suite, pts in summary["scalable"].items():
        p = pts[-1]
        tl_s = p["tinylamb_s"]
        dd_s = p["duckdb_s"]
        ls_s = p["lakeserve_s"]
        tl_str = f"{tl_s:7.3f}s" if tl_s is not None else "INCOMPLETE"
        if dd_s is not None and tl_s:
            dd_str = f"{dd_s:7.3f}s ({dd_s/tl_s:5.2f}x)"
        elif dd_s is not None:
            dd_str = f"{dd_s:7.3f}s"
        else:
            dd_str = "INCOMPLETE"
        if ls_s is not None and tl_s:
            ls_str = f"{ls_s:7.3f}s ({ls_s/tl_s:5.2f}x)"
        elif ls_s is not None:
            ls_str = f"{ls_s:7.3f}s"
        else:
            ls_str = f"TIMEOUT ({p['lakeserve_ok']}/{p['lakeserve_total_q']})"
        print(f"{suite:10s} | TL={tl_str} | DD={dd_str} | LS={ls_str}")

    print("\n=== 32T/24GiB SIZE @SF=100 ===")
    def fb(b):
        return f"{b/1024**3:5.2f}GiB" if b >= 1024**3 else f"{b/1024**2:6.1f}MiB"
    for suite, pts in summary["scalable"].items():
        p = pts[-1]
        print(f"{suite:10s} | TL={fb(p['tinylamb_bytes'])} | DD={fb(p['duckdb_bytes'])} ({p['duckdb_bytes']/p['tinylamb_bytes']:4.2f}x) | LS={fb(p['lakeserve_bytes'])} ({p['lakeserve_bytes']/p['tinylamb_bytes']:4.2f}x)")

    print("\n=== 32T/24GiB FIXED 4 SUITES ===")
    for label, v in summary["fixed"].items():
        print(
            f"{label:26s} | Speed: TL={v['tinylamb_s']*1000:5.2f}ms DD={v['duckdb_s']*1000:5.2f}ms LS={v['lakeserve_s']*1000:6.2f}ms | "
            f"Size: TL={v['tinylamb_bytes']/1024:6.1f}KiB DD={v['duckdb_bytes']/1024:6.1f}KiB LS={v['lakeserve_bytes']/1024:6.1f}KiB"
        )

    plt.rcParams.update({
        "font.size": 9,
        "axes.titlesize": 10.5,
        "axes.titleweight": "bold",
        "axes.grid": True,
        "grid.alpha": 0.25,
        "grid.linestyle": "--",
        "axes.spines.top": False,
        "axes.spines.right": False,
    })

    C_TL = "#2563eb"
    C_DD = "#f59e0b"
    C_LS = "#10b981"

    scalable_specs = [
        ("tpch", "TPC-H (22Q)"),
        ("tpcds", "TPC-DS (99Q)"),
        ("clickbench", "ClickBench (43Q, 100K-100M)"),
        ("job", "JOB / IMDb (5Q)"),
        ("stats_ceb", "STATS-CEB (5Q)"),
        ("h2o", "H2O GroupBy (6Q)"),
        ("ldbc_snb", "LDBC-SNB (5Q)"),
        ("bigbench", "BigBench (5Q)"),
    ]
    fixed_items = list(summary["fixed"].items())

    # ---------------- FIGURE 1: SPEED (32T) ----------------
    fig1, axes1 = plt.subplots(3, 4, figsize=(21, 13.8))
    fig1.suptitle(
        "TinyLamb (TLCS) vs DuckDB 2.0.0 vs Lakeserve 0.2.0 (Iceberg) — 32 Threads / 24 GiB\n"
        "Query Latency Across 12 Suites & Scale Factors (evo-x2, 32T, 24 GiB limit, lower is faster)",
        fontsize=13.5, fontweight="bold", y=0.985,
    )

    for idx, (key, title) in enumerate(scalable_specs):
        ax = axes1[idx // 4, idx % 4]
        pts = summary["scalable"][key]
        sfs = [p["sf"] for p in pts]
        tl_pts = [(p["sf"], max(p["tinylamb_s"], 1e-4)) for p in pts if p["tinylamb_s"] is not None]
        dd_pts = [(p["sf"], max(p["duckdb_s"], 1e-4)) for p in pts if p["duckdb_s"] is not None]
        ls_pts = [(p["sf"], max(p["lakeserve_s"], 1e-4)) for p in pts if p["lakeserve_s"] is not None]

        if tl_pts:
            ax.plot([x for x, _ in tl_pts], [y for _, y in tl_pts], "o-", color=C_TL, linewidth=2.3, markersize=6, label="TinyLamb (TLCS)", zorder=4)
        if dd_pts:
            ax.plot([x for x, _ in dd_pts], [y for _, y in dd_pts], "s--", color=C_DD, linewidth=1.9, markersize=5.5, label="DuckDB 2.0.0", zorder=3)
        if ls_pts:
            ax.plot([x for x, _ in ls_pts], [y for _, y in ls_pts], "^-.", color=C_LS, linewidth=2.0, markersize=6, label="Lakeserve 0.2.0", zorder=2)

        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xticks(sfs)
        ax.set_xticklabels([sf_label(x) for x in sfs], fontsize=8)
        ax.xaxis.set_minor_locator(ticker.NullLocator())
        ax.set_title(title)
        if idx % 4 == 0:
            ax.set_ylabel("Total Latency (s, log)")
        ax.set_xlabel("Scale Factor (SF)" if key != "clickbench" else "Rows Scale (0.1=100K..100=100M)")

        p_last = pts[-1]
        last_sf = sf_label(p_last["sf"])
        tl_last = p_last["tinylamb_s"]
        dd_last = p_last["duckdb_s"]
        ls_last = p_last["lakeserve_s"]
        tl_lbl = f"{tl_last:.2f}s" if tl_last is not None else "INCOMPLETE"
        dd_ratio = f"{dd_last / tl_last:.2f}x vs DD" if (dd_last is not None and tl_last) else "DD: N/A"
        if ls_last is not None and tl_last:
            r_ls = ls_last / tl_last
            ann = (
                f"@SF={last_sf}: TL {tl_lbl} | LS {ls_last:.2f}s\n"
                f"TL: {dd_ratio} | {r_ls:.2f}x vs LS"
            )
        elif ls_last is not None:
            ann = f"@SF={last_sf}: TL {tl_lbl} | LS {ls_last:.2f}s\n{dd_ratio}"
        else:
            prev = next(
                (p for p in reversed(pts[:-1]) if p["lakeserve_s"] is not None and p["tinylamb_s"]),
                None,
            )
            fail_info = f"{p_last['lakeserve_ok']}/{p_last['lakeserve_total_q']} ok"
            errs = p_last.get("lakeserve_errors") or {}
            if errs:
                fail_info = f"{','.join(sorted(errs))} fail ({fail_info})"
            if prev is not None:
                r_ls_prev = prev["lakeserve_s"] / prev["tinylamb_s"]
                ann = (
                    f"@SF={last_sf}: TL {tl_lbl} ({dd_ratio})\n"
                    f"LS @SF={sf_label(prev['sf'])}: {prev['lakeserve_s']:.1f}s ({r_ls_prev:.0f}x) | @SF={last_sf}: {fail_info}"
                )
            else:
                ann = (
                    f"@SF={last_sf}: TL {tl_lbl} ({dd_ratio})\n"
                    f"LS @SF={last_sf}: {fail_info}"
                )
        ax.text(
            0.03, 0.96, ann,
            transform=ax.transAxes, ha="left", va="top", fontsize=7.4, fontweight="bold",
            bbox=dict(boxstyle="round,pad=0.25", facecolor="#f8fafc", edgecolor="#cbd5e1", alpha=0.92),
        )
        if idx == 0:
            ax.legend(loc="lower right", frameon=True, fontsize=8.5)

    for j, (label, vals) in enumerate(fixed_items):
        ax = axes1[2, j]
        engs = ["TinyLamb", "DuckDB", "Lakeserve"]
        ts = [vals["tinylamb_s"], vals["duckdb_s"], vals["lakeserve_s"]]
        bars = ax.bar(engs, ts, color=[C_TL, C_DD, C_LS], edgecolor=["#1e3a8a", "#92400e", "#065f46"], width=0.55)
        ax.set_ylim(0, max(ts) * 1.32)
        for bar, v in zip(bars, ts):
            ax.text(
                bar.get_x() + bar.get_width() / 2, v + max(ts) * 0.025,
                f"{v*1000:.1f}ms" if v < 1.0 else f"{v:.2f}s",
                ha="center", va="bottom", fontsize=8.5, fontweight="bold",
            )
        r_dd = vals["duckdb_s"] / vals["tinylamb_s"]
        r_ls = vals["lakeserve_s"] / vals["tinylamb_s"]
        ax.set_title(f"{label} [Fixed]")
        if j == 0:
            ax.set_ylabel("Total Latency (s)")
        ax.text(
            0.5, 0.95, f"TL: {r_dd:.2f}x vs DD | {r_ls:.2f}x vs LS",
            transform=ax.transAxes, ha="center", va="top", fontsize=8, fontweight="bold",
            bbox=dict(boxstyle="round,pad=0.25", facecolor="#f8fafc", edgecolor="#cbd5e1", alpha=0.92),
        )

    fig1.text(
        0.5, 0.008,
        "All 3 engines freshly measured on evo-x2 (32 threads, 24 GiB limit, UTC, 1 warmup + 3 measured medians; Lakeserve query result reuse disabled). Ratios >1.00x mean TinyLamb is faster.",
        ha="center", fontsize=8.5, color="#475569", style="italic",
    )
    plt.tight_layout(rect=[0, 0.022, 1, 0.945])
    out_speed = PLOT_OUT / "evo_x2_12suites_tl_dd_ls_32t_speed.png"
    plt.savefig(out_speed, dpi=160)
    plt.close(fig1)
    print(f"\n[plot] Saved {out_speed}", flush=True)

    # ---------------- FIGURE 2: ON-DISK SIZE (32T) ----------------
    fig2, axes2 = plt.subplots(3, 4, figsize=(21, 13.8))
    fig2.suptitle(
        "TinyLamb (TLCS) vs DuckDB 2.0.0 vs Lakeserve 0.2.0 (Iceberg) — 32 Threads / 24 GiB\n"
        "On-Disk Storage Size Across 12 Suites & Scale Factors (evo-x2, lower is smaller)",
        fontsize=13.5, fontweight="bold", y=0.985,
    )

    for idx, (key, title) in enumerate(scalable_specs):
        ax = axes2[idx // 4, idx % 4]
        pts = summary["scalable"][key]
        sfs = [p["sf"] for p in pts]
        tl_mb = [max(p["tinylamb_bytes"], 1) / (1024.0 * 1024.0) for p in pts]
        dd_mb = [max(p["duckdb_bytes"], 1) / (1024.0 * 1024.0) for p in pts]
        ls_mb = [max(p["lakeserve_bytes"], 1) / (1024.0 * 1024.0) for p in pts]

        ax.plot(sfs, tl_mb, "o-", color=C_TL, linewidth=2.3, markersize=6, label="TinyLamb (TLCS)", zorder=4)
        ax.plot(sfs, dd_mb, "s--", color=C_DD, linewidth=1.9, markersize=5.5, label="DuckDB 2.0.0", zorder=3)
        ax.plot(sfs, ls_mb, "^-.", color=C_LS, linewidth=2.0, markersize=6, label="Lakeserve 0.2.0 (Iceberg)", zorder=2)

        ax.set_xscale("log")
        ax.set_yscale("log")
        ax.set_xticks(sfs)
        ax.set_xticklabels([sf_label(x) for x in sfs], fontsize=8)
        ax.xaxis.set_minor_locator(ticker.NullLocator())
        ax.set_title(title)
        if idx % 4 == 0:
            ax.set_ylabel("On-Disk Size (MiB, log)")
        ax.set_xlabel("Scale Factor (SF)" if key != "clickbench" else "Rows Scale (0.1=100K..100=100M)")

        p_last = pts[-1]
        r_dd = p_last["duckdb_bytes"] / p_last["tinylamb_bytes"]
        r_ls = p_last["lakeserve_bytes"] / p_last["tinylamb_bytes"]
        def fb_short(b):
            return f"{b/1024**3:.2f}GiB" if b >= 1024**3 else f"{b/1024**2:.1f}MiB"
        ann = (
            f"@SF=100: TL {fb_short(p_last['tinylamb_bytes'])} | LS {fb_short(p_last['lakeserve_bytes'])}\n"
            f"TL: {r_dd:.2f}x vs DD | {r_ls:.2f}x vs LS"
        )
        ax.text(
            0.03, 0.96, ann,
            transform=ax.transAxes, ha="left", va="top", fontsize=7.4, fontweight="bold",
            bbox=dict(boxstyle="round,pad=0.25", facecolor="#f8fafc", edgecolor="#cbd5e1", alpha=0.92),
        )
        if idx == 0:
            ax.legend(loc="lower right", frameon=True, fontsize=8.5)

    for j, (label, vals) in enumerate(fixed_items):
        ax = axes2[2, j]
        engs = ["TinyLamb", "DuckDB", "Lakeserve"]
        bs = [vals["tinylamb_bytes"], vals["duckdb_bytes"], vals["lakeserve_bytes"]]
        use_mb = max(bs) >= 1024 * 1024
        disp = [b / (1024.0 * 1024.0) if use_mb else b / 1024.0 for b in bs]
        unit = "MiB" if use_mb else "KiB"
        bars = ax.bar(engs, disp, color=[C_TL, C_DD, C_LS], edgecolor=["#1e3a8a", "#92400e", "#065f46"], width=0.55)
        ax.set_ylim(0, max(disp) * 1.30)
        for bar, v in zip(bars, disp):
            ax.text(
                bar.get_x() + bar.get_width() / 2, v + max(disp) * 0.025,
                f"{v:.2f}{unit}" if use_mb else f"{v:.1f}{unit}",
                ha="center", va="bottom", fontsize=8.5, fontweight="bold",
            )
        r_dd = vals["duckdb_bytes"] / vals["tinylamb_bytes"]
        r_ls = vals["lakeserve_bytes"] / vals["tinylamb_bytes"]
        ax.set_title(f"{label} [Fixed]")
        if j == 0:
            ax.set_ylabel(f"On-Disk Size ({unit})")
        ax.text(
            0.5, 0.95, f"TL: {r_dd:.2f}x vs DD | {r_ls:.2f}x vs LS",
            transform=ax.transAxes, ha="center", va="top", fontsize=8, fontweight="bold",
            bbox=dict(boxstyle="round,pad=0.25", facecolor="#f8fafc", edgecolor="#cbd5e1", alpha=0.92),
        )

    fig2.text(
        0.5, 0.008,
        "On-disk sizes: TinyLamb TLCS compact directory, DuckDB single-file .duckdb, Lakeserve Iceberg warehouse directory (32T write). Ratios >1.00x mean TinyLamb is smaller.",
        ha="center", fontsize=8.5, color="#475569", style="italic",
    )
    plt.tight_layout(rect=[0, 0.022, 1, 0.945])
    out_size = PLOT_OUT / "evo_x2_12suites_tl_dd_ls_32t_size.png"
    plt.savefig(out_size, dpi=160)
    plt.close(fig2)
    print(f"[plot] Saved {out_size}", flush=True)


if __name__ == "__main__":
    main()
