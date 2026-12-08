"""Time the benchmark queries on every layout with Spark and DuckDB.

Per (engine, layout, query): one untimed warm-up run, then ``--repeats`` timed
runs; we keep every sample and report the median. Results of every run are
normalised and compared across layouts, so a layout that returned different
answers would fail the benchmark instead of looking fast.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import statistics
import time
from datetime import datetime, timezone

from . import config
from .ingest import layout_state, table_dir
from .queries import QUERIES, normalise


def _digest(rows) -> str:
    return hashlib.sha256(json.dumps(normalise(rows), default=str).encode()).hexdigest()[:12]


def _time(fn, repeats: int) -> tuple[list[float], str]:
    digest = _digest(fn())  # warm-up (JIT, metadata cache, OS page cache)
    samples = []
    for _ in range(repeats):
        t0 = time.perf_counter()
        rows = fn()
        samples.append((time.perf_counter() - t0) * 1000)
        d = _digest(rows)
        if d != digest:
            raise AssertionError("non-deterministic result between runs")
    return samples, digest


def bench_spark(layouts: list[str], repeats: int) -> dict:
    from .spark import get_spark
    spark = get_spark("benchmark")
    out: dict = {}
    try:
        for name in layouts:
            lay = config.layout(name)
            spark.catalog.clearCache()
            out[name] = {}
            for q in QUERIES:
                sql = q.spark.format(events=lay.table, dim=config.DIM_TABLE)
                samples, digest = _time(lambda: spark.sql(sql).collect(), repeats)
                out[name][q.id] = {"median_ms": round(statistics.median(samples), 1),
                                   "samples_ms": [round(s, 1) for s in samples], "digest": digest}
                print(f"[bench spark ] {name:<13} {q.id} median {out[name][q.id]['median_ms']:>8.1f} ms")
    finally:
        spark.stop()
    return out


def _duckdb_events_source(con, name: str) -> tuple[str, str]:
    """Prefer DuckDB's native Iceberg reader; fall back to the snapshot's file list."""
    lay = config.layout(name)
    try:
        con.execute("LOAD iceberg")
        src = f"iceberg_scan('{table_dir(lay.table)}')"
        con.execute(f"SELECT count(*) FROM {src}").fetchall()
        return src, "iceberg_scan"
    except Exception as exc:  # extension missing/offline or metadata it cannot read
        print(f"[bench duckdb] iceberg_scan unavailable for {name} ({type(exc).__name__}); using file list")
    files = json.loads((config.STATE_DIR / f"files_{name}.json").read_text())
    return "read_parquet([" + ", ".join(f"'{f}'" for f in files) + "])", "read_parquet(snapshot files)"


def bench_duckdb(layouts: list[str], repeats: int) -> tuple[dict, str]:
    import duckdb

    try:
        boot = duckdb.connect()
        boot.execute("INSTALL iceberg")
        boot.close()
    except Exception as exc:
        print(f"[bench duckdb] could not install iceberg extension: {exc}")
    dim_files = [str(p) for p in (table_dir(config.DIM_TABLE) / "data").rglob("*.parquet")]
    out: dict = {}
    mode = ""
    for name in layouts:
        con = duckdb.connect()
        src, mode = _duckdb_events_source(con, name)
        con.execute(f"CREATE VIEW events AS SELECT * FROM {src}")
        con.execute("CREATE VIEW dim AS SELECT * FROM read_parquet([" + ", ".join(f"'{f}'" for f in dim_files) + "])")
        out[name] = {}
        for q in QUERIES:
            sql = q.duckdb.format(events="events", dim="dim")
            samples, digest = _time(lambda: con.execute(sql).fetchall(), repeats)
            out[name][q.id] = {"median_ms": round(statistics.median(samples), 1),
                               "samples_ms": [round(s, 1) for s in samples], "digest": digest}
            print(f"[bench duckdb] {name:<13} {q.id} median {out[name][q.id]['median_ms']:>8.1f} ms")
        con.close()
    return out, mode


def check_consistency(engine_results: dict) -> dict:
    """Every layout must return the same answer for a query (per engine)."""
    report = {}
    for q in QUERIES:
        digests = {lay: res[q.id]["digest"] for lay, res in engine_results.items()}
        report[q.id] = len(set(digests.values())) == 1
        if not report[q.id]:
            raise AssertionError(f"{q.id}: layouts disagree: {digests}")
    return report


def run(layouts: list[str] | None = None, repeats: int = 5, engines: tuple[str, ...] = ("spark", "duckdb")) -> dict:
    layouts = layouts or [lay.name for lay in config.LAYOUTS]
    missing = [n for n in layouts if layout_state(n) is None]
    if missing:
        raise SystemExit(f"layouts not ingested yet: {missing}")
    result: dict = {"repeats": repeats, "started_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    "engines": {}}
    if "spark" in engines:
        res = bench_spark(layouts, repeats)
        result["engines"]["spark"] = {"source": "Iceberg SparkCatalog (hadoop)", "results": res,
                                      "consistent": check_consistency(res)}
    if "duckdb" in engines:
        res, mode = bench_duckdb(layouts, repeats)
        result["engines"]["duckdb"] = {"source": mode, "results": res, "consistent": check_consistency(res)}
    config.STATE_DIR.mkdir(parents=True, exist_ok=True)
    (config.STATE_DIR / "benchmark.json").write_text(json.dumps(result, indent=2))
    return result


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("layouts", nargs="*")
    p.add_argument("--repeats", type=int, default=5)
    p.add_argument("--engines", default="spark,duckdb")
    a = p.parse_args(argv)
    run(a.layouts or None, a.repeats, tuple(a.engines.split(",")))


if __name__ == "__main__":
    main()
