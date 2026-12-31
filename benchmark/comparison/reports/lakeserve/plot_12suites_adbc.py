#!/usr/bin/env python3
"""Generate 3×4 speed and size plots from ADBC results.

Adapted from the EVO-X2 plot_full_32t_4engines.py report. Retains its summary
layout, suite order, series colors and log-scale charts.
"""

import argparse
import json
import math
from pathlib import Path


ENGINES = (
    ("tinylamb", "TinyLamb", "#2563eb", "o-"),
    ("duckdb", "DuckDB", "#f59e0b", "s--"),
    ("clickhouse", "ClickHouse", "#dc2626", "^:"),
    ("lakeserve", "Lakeserve", "#059669", "D-."),
    ("spanner_omni", "Spanner Omni", "#7c3aed", "P-"),
)
SCALABLE = {
    "tpch": "TPC-H (22Q)",
    "tpcds": "TPC-DS (99Q)",
    "clickbench": "ClickBench (43Q)",
    "job": "JOB / IMDb (5Q)",
    "stats_ceb": "STATS-CEB (5Q)",
    "h2o": "H2O GroupBy (6Q)",
    "ldbc_snb": "LDBC-SNB (5Q)",
    "bigbench": "BigBench (5Q)",
}
FIXED = {
    "costbench": "CostBench (Mixed)",
    "pbench": "Snowflake BI (PBench 4Q)",
    "iceberg": "Iceberg SQL (v2 Del 4Q)",
    "public_bi": "Public BI (MLB_11 6Q)",
}


def group_name(suite, scale):
    return f"{suite}-sf{scale:g}".replace(".", "_") if scale is not None else suite


def read_results(raw, *, allow_partial=False):
    run = json.loads((raw / "summary.json").read_text())
    engines = set(run["engines"])
    if (run["transport"] != "adbc" or len(engines) != len(run["engines"])
            or not {"duckdb", "tinylamb"} <= engines <= {key for key, *_ in ENGINES}):
        raise ValueError("Expected an ADBC run including TinyLamb and DuckDB")
    expected = {(suite, scale) for suite in run["suites"]
                for scale in ([None] if suite in FIXED else run["scales"])}
    completed = {(row["suite"], row["scale"]): row for row in run["groups"]}
    if len(completed) != len(run["groups"]) or not completed.keys() <= expected:
        raise ValueError("Unexpected or repeated suite/scale")
    missing = expected - completed.keys()
    if missing and not allow_partial:
        raise ValueError(f"{len(missing)} suite/scale groups are missing")
    result = dict(engines=run["engines"], threads=run["threads"], sfs=run["scales"], scalable={}, fixed={},
                  transport="adbc", timing=run["timing"], expected_groups=len(expected),
                  completed_groups=len(completed), host=run.get("host", "evo-x2"),
                  memory_mib=run.get("memory_mib"),
                  storage_measurement="Logical bytes of persisted data files. TinyLamb SQL fixtures "
                                      "include WAL and compact fixtures use checkpoint files.",
                  timings_coverage="sum of medians on items verified across all selected DBs",
                  fixed_timing_modes={"pbench": "SELECT", "costbench": "mixed"})
    for (suite, scale), summary in completed.items():
        filename = group_name(suite, scale) + ".json"
        data = json.loads((raw / filename).read_text())
        if data["summary"] != summary:
            raise ValueError(f"{filename} does not match the run manifest")
        measured = set()
        medians = {key: {} for key in engines}
        for record in data["records"]:
            if not record["transport"].startswith("adbc-"):
                raise ValueError(f"{filename} includes a timing outside ADBC")
            # The original Snowflake BI chart aggregates the four SELECTs.
            if suite == "pbench" and record["mode"] != "SELECT":
                continue
            key = record["query"], record.get("mode")
            measured.add(key)
            median = record.get("median_ms")
            if not {"error", "validation_error"} & record.keys() and median and math.isfinite(median) and median > 0:
                medians[record["engine"]][key] = median
        common = set.intersection(*(set(values) for values in medians.values()))
        if suite != "pbench" and (len(common), len(measured)) != (summary["common"], summary["measured"]):
            raise ValueError(f"{filename} does not have the expected measurements")
        verified = {key: len(values) for key, values in medians.items()}
        point = dict(common_q=len(common), total_q=len(measured),
                     verified_by_engine=verified, raw=filename)
        if "lakeserve" in engines:
            point.update(lakeserve_ok=verified["lakeserve"], lakeserve_total_q=len(measured))
        for name in engines:
            point[f"{name}_s"] = math.fsum(medians[name][key] for key in common) / 1000 if common else None
            point[f"{name}_bytes"] = summary.get("storage_bytes", {}).get(name)
        if scale is None:
            result["fixed"][FIXED[suite]] = point
        else:
            result["scalable"].setdefault(suite, []).append(dict(sf=scale, **point))
    for points in result["scalable"].values():
        points.sort(key=lambda point: point["sf"])
    return result


def fmt_value(x, size):
    if x is None or not math.isfinite(x):
        return "N/A"
    if not size:
        return f"{x * 1000:.1f}ms" if x < 1 else f"{x:.2f}s"
    if x >= 1024**3:
        return f"{x / 1024**3:.2f} GiB"
    if x >= 1024**2:
        return f"{x / 1024**2:.1f} MiB"
    return f"{x / 1024:.1f} KiB"


def ratios(point, field):
    base = point.get(f"tinylamb_{field}")
    if not base or base <= 0:
        return ""
    if "clickhouse_s" not in point and "lakeserve_s" not in point and "spanner_omni_s" not in point:
        duck = point.get(f"duckdb_{field}")
        return f"TL / DuckDB  {base / duck:.2f}×" if duck else ""
    labels = {"duckdb": "DD", "clickhouse": "CH", "lakeserve": "LS", "spanner_omni": "SO"}
    return " | ".join(f"{value / base:.2f}× {label}" for key, label in labels.items()
                      if (value := point.get(f"{key}_{field}")) is not None)


def plot(result, output, *, size=False):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    from matplotlib.ticker import NullLocator

    plt.rcParams.update({"font.size": 9, "axes.titlesize": 10.5, "axes.titleweight": "bold",
                         "axes.grid": True, "grid.alpha": .25, "grid.linestyle": "--",
                         "axes.spines.top": False, "axes.spines.right": False})
    fig, axes = plt.subplots(3, 4, figsize=(22, 13.8))
    metric = "On-Disk Storage Size" if size else "Query Latency"
    measurement = "persisted data files" if size else "execute through Arrow EOF"
    settings = f"{result['threads']} threads"
    if result["memory_mib"] is not None:
        settings += f", {result['memory_mib'] / 1024:g} GiB"
    series = [engine for engine in ENGINES if engine[0] in result["engines"]]
    names = " vs ".join(label for _, label, *_ in series)
    fig.suptitle(
        f"{names} — ADBC, {settings}\n"
        f"{metric} Across 12 Suites & Scale Factors ({result['host']}, {measurement}, lower is better)",
        fontsize=13.5, fontweight="bold", y=.985)
    field = "bytes" if size else "s"
    for index, (suite, title) in enumerate(SCALABLE.items()):
        ax = axes[index // 4, index % 4]
        by_sf = {p["sf"]: p for p in result["scalable"].get(suite, [])}
        ticks = []
        for sf in result["sfs"]:
            point = by_sf.get(sf)
            tick = f"{sf:g}"
            if not size and point is not None and point["common_q"] != point["total_q"]:
                tick += f"\n{point['common_q']}/{point['total_q']}"
            ticks.append(tick)
        available = False
        for key, label, color, style in series:
            y = [by_sf.get(sf, {}).get(f"{key}_{field}") for sf in result["sfs"]]
            vals = [v / (1024**2 if size else 1) if v and v > 0 else math.nan for v in y]
            available |= any(math.isfinite(v) for v in vals)
            ax.plot(result["sfs"], vals, style, color=color, linewidth=2 if key == "tinylamb" else 1.8,
                    markersize=5.5, label=label)
        ax.set(xscale="log", yscale="log", title=title,
               xlabel="Scale (millions of rows)" if suite == "clickbench" else "Scale Factor (SF)")
        ax.set_xticks(result["sfs"], ticks, fontsize=8)
        ax.xaxis.set_minor_locator(NullLocator())
        if not available:
            ax.set_ylim(1, 10)
            ax.text(.5, .55, "N/A", transform=ax.transAxes, ha="center")
        if index % 4 == 0:
            ax.set_ylabel("On-Disk Size (MiB, log)" if size else "Total Latency (s, log)")
        if by_sf:
            sf, last = max(by_sf.items())
            coverage = f" ({last['common_q']}/{last['total_q']})" if not size else ""
            note = f"SF {sf:g}{coverage}  TL {fmt_value(last.get(f'tinylamb_{field}'), size)}"
            if relative := ratios(last, field):
                note += f"\n{relative}"
            ax.text(.03, .96, note,
                    transform=ax.transAxes, ha="left", va="top", fontsize=8,
                    bbox=dict(boxstyle="round,pad=.25", facecolor="#f8fafc", edgecolor="#cbd5e1"))
        if index == 0:
            ax.legend(loc="lower right", frameon=True, fontsize=8)
    for index, label in enumerate(FIXED.values()):
        ax = axes[2, index]
        point = result["fixed"].get(label, {})
        raw = [point.get(f"{key}_{field}") for key, *_ in series]
        unit = "s"
        factor = 1
        if size:
            unit, factor = ("MiB", 1024**2) if max((v or 0 for v in raw)) >= 1024**2 else ("KiB", 1024)
        heights = [(v or 0) / factor for v in raw]
        bars = ax.bar([label for _, label, _, _ in series], heights,
                      color=[color for _, _, color, _ in series], width=.58)
        maximum = max(heights) or 1
        ax.set_ylim(0, maximum * 1.32)
        ax.tick_params(axis="x", labelsize=8)
        for bar, v in zip(bars, raw):
            ax.text(bar.get_x() + bar.get_width() / 2, bar.get_height() + maximum * .025,
                    fmt_value(v, size), ha="center", va="bottom", fontsize=8, fontweight="bold")
        title = f"{label} [Fixed]"
        if not size and point and point["common_q"] != point["total_q"]:
            title += f" ({point['common_q']}/{point['total_q']})"
        ax.set_title(title)
        if index == 0:
            ax.set_ylabel(f"On-Disk Size ({unit})" if size else "Total Latency (s)")
        if relative := ratios(point, field):
            ax.text(.5, .95, relative, transform=ax.transAxes, ha="center", va="top", fontsize=8,
                    bbox=dict(boxstyle="round,pad=.25", facecolor="#f0fdf4", edgecolor="#86efac"))
    if not size:
        fig.text(.5, .009,
                 "Points sum per-item medians. Counts below scale factors show verified coverage. "
                 "CostBench includes reads, writes and mixed-round time.",
                 ha="center", fontsize=8)
    plt.tight_layout(rect=[0, .02 if not size else 0, 1, .945])
    kind = "size" if size else "speed"
    prefix = "evo_x2_" if len(series) == 4 else ""
    stem = f"{prefix}12suites_sf_{kind}_{result['threads']}t_{len(series)}eng_adbc"
    fig.savefig(output / f"{stem}.png", dpi=160)
    fig.savefig(output / f"{stem}.svg")
    plt.close(fig)


def export_queries(raw, output):
    """Export paired medians, including excluded measurements and their reasons."""
    import csv

    run = json.loads((raw / "summary.json").read_text())
    with (output / "queries.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["suite", "scale", "query", "mode", "tinylamb_ms", "duckdb_ms",
                         "latency_ratio", "tinylamb_status", "duckdb_status", "chart_included"])
        for group in run["groups"]:
            suite, scale = group["suite"], group["scale"]
            data = json.loads((raw / (group_name(suite, scale) + ".json")).read_text())
            pairs = {}
            for record in data["records"]:
                key = record["query"], record.get("mode")
                pairs.setdefault(key, {})[record["engine"]] = record
            for (query, mode), pair in pairs.items():
                times = []
                errors = []
                for engine in ("tinylamb", "duckdb"):
                    record = pair[engine]
                    ms = record.get("median_ms")
                    times.append(ms)
                    error = record.get("error") or record.get("validation_error")
                    if not ms or not math.isfinite(ms) or ms < 0:
                        error = error or "missing timing"
                    errors.append(error or "")
                ratio = None if any(errors) else times[0] / times[1]
                include = ratio is not None and (suite != "pbench" or mode == "SELECT")
                writer.writerow([suite, scale, query, mode, *times, ratio, *errors, include])


def plot_ratios(result, output):
    """Compare the same common query set as the latency plot."""
    import csv
    import matplotlib
    matplotlib.use("Agg")

    import matplotlib.pyplot as plt
    from matplotlib.colors import LinearSegmentedColormap, Normalize

    scales = result["sfs"]
    grid = []
    for suite, title in SCALABLE.items():
        points = {point["sf"]: point for point in result["scalable"].get(suite, [])}
        grid.append((title, [points.get(sf) for sf in scales]))
    fixed = [(label, [result["fixed"].get(label)]) for label in FIXED.values()]
    colors = LinearSegmentedColormap.from_list("latency", ["#116c71", "#e1f3f0",
                                                          "#f5f6f7", "#fce9df", "#b74017"])
    norm = Normalize(-4, 4, clip=True)
    fig = plt.figure(figsize=(12, 8.2), facecolor="white")
    fig.text(.04, .94, "TinyLamb / DuckDB", fontsize=23, weight="bold", color="#172b40")
    fig.text(.04, .896, f"Elapsed time   ·   {result['threads']} threads   ·   "
             f"{result['host']}   ·   common queries only   ·   lower is better", fontsize=11)
    fig.text(.04, .851, "Below 1×   TinyLamb faster", color="#116c71", weight="bold")
    fig.text(.32, .851, "Above 1×   DuckDB faster", color="#b74017", weight="bold")
    rows = []

    def draw(ax, table, columns):
        ax.set_xlim(0, len(columns))
        ax.set_ylim(len(table), 0)
        ax.axis("off")
        for j, col in enumerate(columns):
            ax.text(j + .5, -.2, col, ha="center", fontsize=10, weight="bold")
        for i, (title, points) in enumerate(table):
            ax.text(-.08, i + .5, title.split(" (")[0], ha="right", va="center", fontsize=11)
            for j, p in enumerate(points):
                value = None
                if p:
                    tl, dd = p["tinylamb_s"], p["duckdb_s"]
                    value = tl / dd if tl and dd else None
                    rows.append([title, columns[j], p["common_q"], p["total_q"], tl, dd, value])
                z = math.log2(value) if value else 0
                face = colors(norm(z)) if value else "#e9edf1"
                ax.add_patch(plt.Rectangle((j, i), 1, 1, fc=face, ec="white", lw=2))
                color = "white" if abs(z) >= 3.25 else "#182939"
                label = f"{value:.2f}×" if value else ("N/A" if p else "—")
                ax.text(j + .5, i + .40, label, ha="center", va="center",
                        color=color, fontsize=12, weight="bold")
                if p:
                    ax.text(j + .5, i + .73, f"{p['common_q']}/{p['total_q']}",
                            ha="center", va="center", color=color, fontsize=8)
    draw(fig.add_axes([.15, .15, .56, .63]), grid, [f"SF {sf:g}" for sf in scales])
    draw(fig.add_axes([.85, .465, .12, .315]), fixed, ["Fixed"])
    fig.text(.04, .082, "Times sum per-item medians. Counts show included / measured items. "
             "Missing groups are marked —.", fontsize=10)
    fig.text(.04, .047, "ClickBench scale is in millions of rows. PBench uses SELECTs. "
             "CostBench includes mixed reads and writes.", fontsize=10)
    for ext in ("png", "svg"):
        fig.savefig(output / f"latency_ratios.{ext}", dpi=180)
    plt.close(fig)
    with (output / "latency_ratios.csv").open("w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["suite", "scale", "included", "measured", "tinylamb_s", "duckdb_s", "ratio"])
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--allow-partial", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    result = read_results(args.raw, allow_partial=args.allow_partial)
    (args.output / f"summary_12suites_sf_{result['threads']}t_{len(result['engines'])}eng_adbc.json").write_text(
        json.dumps(result, indent=2) + "\n")
    plot(result, args.output)
    plot(result, args.output, size=True)
    if len(result["engines"]) == 2:
        plot_ratios(result, args.output)
        export_queries(args.raw, args.output)


if __name__ == "__main__":
    main()
