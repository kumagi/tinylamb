#!/usr/bin/env python3
"""Generate the EVO-X2 four-engine 3×4 speed and size plots from ADBC results.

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
)
SCALABLE = {
    "tpch": "TPC-H (22Q)",
    "tpcds": "TPC-DS (99Q)",
    "clickbench": "ClickBench (43Q, 100K–100M)",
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
    engines = {key for key, *_ in ENGINES}
    if run["transport"] != "adbc" or set(run["engines"]) != engines:
        raise ValueError("Expected one ADBC run including all four databases")
    expected = {(suite, scale) for suite in run["suites"]
                for scale in ([None] if suite in FIXED else run["scales"])}
    completed = {(row["suite"], row["scale"]): row for row in run["groups"]}
    if len(completed) != len(run["groups"]) or not completed.keys() <= expected:
        raise ValueError("Unexpected or repeated suite/scale")
    missing = expected - completed.keys()
    if missing and not allow_partial:
        raise ValueError(f"{len(missing)} suite/scale groups are missing")
    result = dict(threads=run["threads"], sfs=run["scales"], scalable={}, fixed={},
                  transport="adbc", timing=run["timing"], expected_groups=len(expected),
                  completed_groups=len(completed), host=run.get("host", "evo-x2"),
                  memory_mib=run.get("memory_mib"),
                  storage_measurement="Logical bytes of persisted data files. TinyLamb SQL fixtures "
                                      "include WAL and compact fixtures use checkpoint files.",
                  timings_coverage="sum of medians on items verified across all four DBs",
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
                     lakeserve_ok=verified["lakeserve"], lakeserve_total_q=len(measured),
                     verified_by_engine=verified, raw=filename)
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
    labels = {"duckdb": "DD", "clickhouse": "CH", "lakeserve": "LS"}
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
    fig.suptitle(
        f"TinyLamb vs DuckDB vs ClickHouse vs Lakeserve — ADBC, {settings}\n"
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
        for key, label, color, style in ENGINES:
            y = [by_sf.get(sf, {}).get(f"{key}_{field}") for sf in result["sfs"]]
            vals = [v / (1024**2 if size else 1) if v and v > 0 else math.nan for v in y]
            available |= any(math.isfinite(v) for v in vals)
            ax.plot(result["sfs"], vals, style, color=color, linewidth=2 if key == "tinylamb" else 1.8,
                    markersize=5.5, label=label)
        ax.set(xscale="log", yscale="log", title=title,
               xlabel="Rows Scale (0.1=100K…100=100M)" if suite == "clickbench" else "Scale Factor (SF)")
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
        raw = [point.get(f"{key}_{field}") for key, *_ in ENGINES]
        unit = "s"
        factor = 1
        if size:
            unit, factor = ("MiB", 1024**2) if max((v or 0 for v in raw)) >= 1024**2 else ("KiB", 1024)
        heights = [(v or 0) / factor for v in raw]
        bars = ax.bar([label for _, label, _, _ in ENGINES], heights,
                      color=[color for _, _, color, _ in ENGINES], width=.58)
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
    fig.savefig(output / f"evo_x2_12suites_sf_{kind}_{result['threads']}t_4eng_adbc.png", dpi=160)
    plt.close(fig)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("raw", type=Path)
    parser.add_argument("output", type=Path)
    parser.add_argument("--allow-partial", action="store_true")
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    result = read_results(args.raw, allow_partial=args.allow_partial)
    (args.output / f"summary_12suites_sf_{result['threads']}t_4eng_adbc.json").write_text(
        json.dumps(result, indent=2) + "\n")
    plot(result, args.output)
    plot(result, args.output, size=True)


if __name__ == "__main__":
    main()
