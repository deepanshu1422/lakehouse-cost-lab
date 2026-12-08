"""Combine raw manifest, per-layout stats and benchmark timings into
``results/results.json`` and a human-readable ``results/report.md``."""
from __future__ import annotations

import json
import math
import os
import platform
import subprocess
from datetime import datetime, timezone

from . import config
from .ingest import layout_state, raw_manifest
from .queries import QUERIES

# S3 Standard storage, us-east-1, per GB-month (published tiered list price).
S3_TIERS = [(50 * 1024, 0.023), (450 * 1024, 0.022), (math.inf, 0.021)]
PB_GB = 1024 * 1024


def s3_monthly_cost(gb: float) -> float:
    cost, left = 0.0, gb
    for size, price in S3_TIERS:
        take = min(left, size)
        cost += take * price
        left -= take
        if left <= 0:
            break
    return cost


def _env() -> dict:
    env = {"platform": platform.platform(), "machine": platform.machine(), "python": platform.python_version(),
           "cpus": os.cpu_count()}
    try:
        env["memory_gb"] = round(os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") / 1e9, 1)
    except (ValueError, OSError, AttributeError):
        pass
    for mod in ("pyspark", "duckdb", "pyarrow"):
        try:
            env[mod] = __import__(mod).__version__
        except Exception:
            pass
    from .spark import ICEBERG_VERSION
    env["iceberg"] = ICEBERG_VERSION
    try:
        env["java"] = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr.splitlines()[0]
    except Exception:
        pass
    return env


def _geomean(xs: list[float]) -> float:
    return math.exp(sum(math.log(x) for x in xs) / len(xs))


def build() -> dict:
    manifest = raw_manifest()
    bench = json.loads((config.STATE_DIR / "benchmark.json").read_text())
    layouts = []
    base = layout_state(config.BASELINE)
    base_bytes = base["stats"]["data_bytes"]
    for lay in config.LAYOUTS:
        st = layout_state(lay.name)
        if st is None:
            continue
        s = st["stats"]
        ratio = s["data_bytes"] / base_bytes
        entry = {
            "name": lay.name, "title": lay.title, "description": lay.description, "table": lay.table,
            "config": {"codec_final": "zstd" if lay.rewrite_strategy else lay.codec,
                       "distribution": lay.distribution, "local_sort": list(lay.local_sort),
                       "rewrite": lay.rewrite_strategy, "rewrite_sort_order": lay.rewrite_sort_order,
                       "target_file_mb": 512 if lay.rewrite_strategy else lay.target_file_mb,
                       "row_group_mb": 8 if lay.rewrite_strategy else lay.row_group_mb},
            "stats": s,
            "stats_before_rewrite": st.get("stats_before_rewrite"),
            "write_seconds": st.get("write_seconds"),
            "rewrite_seconds": st.get("rewrite_seconds"),
            "storage_saved_pct": round((1 - ratio) * 100, 1),
            "compression_ratio_vs_raw_csv": round(manifest["raw_bytes"] / s["data_bytes"], 2),
            "extrapolation_1pb": {
                "tb": round(ratio * 1024, 1),
                "s3_usd_month": round(s3_monthly_cost(ratio * PB_GB)),
            },
            "latency": {},
            "speedup": {},
        }
        for engine, eres in bench["engines"].items():
            r = eres["results"].get(lay.name)
            if not r:
                continue
            b = eres["results"][config.BASELINE]
            entry["latency"][engine] = {q.id: r[q.id]["median_ms"] for q in QUERIES}
            sp = {q.id: round(b[q.id]["median_ms"] / r[q.id]["median_ms"], 2) for q in QUERIES}
            sp["geomean"] = round(_geomean([sp[q.id] for q in QUERIES]), 2)
            entry["speedup"][engine] = sp
        layouts.append(entry)

    base_cost = next(x for x in layouts if x["name"] == config.BASELINE)["extrapolation_1pb"]["s3_usd_month"]
    for x in layouts:
        x["extrapolation_1pb"]["s3_usd_month_saved"] = base_cost - x["extrapolation_1pb"]["s3_usd_month"]

    best = max(layouts, key=lambda x: x["storage_saved_pct"])
    fastest = {e: max(layouts, key=lambda x: x["speedup"].get(e, {}).get("geomean", 0))["name"]
               for e in bench["engines"]}
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "dataset": {**manifest["spec"], "raw_csv_bytes": manifest["raw_bytes"], "raw_files": manifest["files"],
                    "generate_seconds": manifest["seconds"]},
        "environment": _env(),
        "baseline": config.BASELINE,
        "queries": [{"id": q.id, "name": q.name, "profile": q.profile, "description": q.description,
                     "spark_sql": q.spark, "duckdb_sql": q.duckdb} for q in QUERIES],
        "benchmark": {"repeats": bench["repeats"], "warmup_runs": 1, "statistic": "median",
                      "engines": {e: {"source": v["source"], "results_identical_across_layouts": v["consistent"]}
                                  for e, v in bench["engines"].items()},
                      "raw": {e: v["results"] for e, v in bench["engines"].items()}},
        "layouts": layouts,
        "headline": {
            "best_storage_layout": best["name"],
            "best_storage_saved_pct": best["storage_saved_pct"],
            "fastest_layout_by_engine": fastest,
            "fastest_geomean_speedup": {e: next(x for x in layouts if x["name"] == n)["speedup"][e]["geomean"]
                                        for e, n in fastest.items()},
            "s3_usd_month_saved_at_1pb": best["extrapolation_1pb"]["s3_usd_month_saved"],
        },
        "pricing_note": ("Extrapolation, not a measurement: assumes the naive layout holds 1 PB and every other "
                         "layout keeps the byte ratio measured here; S3 Standard us-east-1 tiered list price "
                         "($0.023/$0.022/$0.021 per GB-month). Ignores request, egress and compute costs."),
    }


def _mb(b: int) -> str:
    return f"{b / 1e6:,.1f}"


def markdown(res: dict) -> str:
    d = res["dataset"]
    lines = [
        "# Lakehouse Cost Lab: results",
        "",
        f"Generated {res['generated_at']} on {res['environment'].get('machine')} "
        f"({res['environment'].get('cpus')} cores). Dataset: {d['rows']:,} synthetic clickstream rows over "
        f"{d['days']} days, {d['raw_csv_bytes'] / 1e9:.2f} GB of raw CSV. Each query: 1 warm-up + "
        f"{res['benchmark']['repeats']} timed runs, median reported.",
        "",
        "## Storage",
        "",
        "| Layout | Data files | Avg file | Size on disk (MB) | Saved vs naive | x smaller than CSV | Write s | Rewrite s |",
        "|---|---:|---:|---:|---:|---:|---:|---:|",
    ]
    for x in res["layouts"]:
        s = x["stats"]
        lines.append(f"| {x['title']} | {s['data_files']:,} | {_mb(s['avg_file_bytes'])} MB | {_mb(s['data_bytes'])} "
                     f"| {x['storage_saved_pct']}% | {x['compression_ratio_vs_raw_csv']} | {x['write_seconds']} "
                     f"| {x['rewrite_seconds'] or '-'} |")
    for engine in res["benchmark"]["engines"]:
        lines += ["", f"## Query latency, {engine} (median ms; speedup vs naive in brackets)", "",
                  "| Layout | " + " | ".join(q["id"] for q in res["queries"]) + " | geomean speedup |",
                  "|---|" + "---:|" * (len(res["queries"]) + 1)]
        for x in res["layouts"]:
            if engine not in x["latency"]:
                continue
            cells = [f"{x['latency'][engine][q['id']]:,.0f} ({x['speedup'][engine][q['id']]}x)" for q in res["queries"]]
            lines.append(f"| {x['title']} | " + " | ".join(cells) + f" | {x['speedup'][engine]['geomean']}x |")
    lines += ["", "Queries:", ""] + [f"- **{q['id']}** {q['name']}: {q['description']}" for q in res["queries"]]
    lines += ["", "## 1 PB extrapolation (S3 Standard storage only)", "",
              "| Layout | TB if naive = 1 PB | $/month | saved $/month |", "|---|---:|---:|---:|"]
    for x in res["layouts"]:
        e = x["extrapolation_1pb"]
        lines.append(f"| {x['title']} | {e['tb']:,} | ${e['s3_usd_month']:,} | ${e['s3_usd_month_saved']:,} |")
    lines += ["", f"_{res['pricing_note']}_", ""]
    return "\n".join(lines)


def main() -> None:
    res = build()
    config.RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    (config.RESULTS_DIR / "results.json").write_text(json.dumps(res, indent=2))
    (config.RESULTS_DIR / "report.md").write_text(markdown(res))
    print(f"[report] wrote {config.RESULTS_DIR / 'results.json'} and report.md")
    print(json.dumps(res["headline"], indent=2))


if __name__ == "__main__":
    main()
