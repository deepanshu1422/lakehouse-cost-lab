"""Ingest the raw CSV landing zone into one Iceberg table per layout.

Each task is idempotent: it writes a marker (``data/state/ingest_<layout>.json``)
holding a fingerprint of its inputs (raw manifest + layout definition) and the
Iceberg snapshot it produced. A re-run with the same inputs whose table is still
at that snapshot is a no-op, so Airflow retries and backfills are safe.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import shutil
import time
from dataclasses import asdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

from . import config
from .config import Layout

EVENTS_SCHEMA = (
    "event_id BIGINT, event_ts TIMESTAMP, event_date DATE, tenant_id STRING, user_id BIGINT, "
    "event_type STRING, country STRING, device STRING, os STRING, payload STRING, "
    "duration_ms INT, revenue DOUBLE, bytes_sent INT, latency_ms FLOAT"
)
DIM_SCHEMA = "tenant_id STRING, plan STRING, region STRING, seats INT"


# ---------------------------------------------------------------- idempotency
def raw_manifest(raw_dir: Path | None = None) -> dict:
    p = Path(raw_dir or config.RAW_DIR) / "_MANIFEST.json"
    if not p.exists():
        raise SystemExit(f"no raw data at {p.parent}; run `lcl generate` first")
    return json.loads(p.read_text())


def fingerprint(lay: Layout, manifest: dict) -> str:
    blob = json.dumps({"layout": asdict(lay), "raw": {k: manifest[k] for k in ("spec", "raw_bytes", "files")}},
                      sort_keys=True, default=str)
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


def should_skip(marker: dict | None, expected_fp: str, current_snapshot: int | None) -> bool:
    """True when a previous run produced exactly this table and it is untouched since."""
    return bool(
        marker
        and marker.get("fingerprint") == expected_fp
        and current_snapshot is not None
        and marker.get("snapshot_id") == current_snapshot
    )


def marker_path(name: str) -> Path:
    return config.STATE_DIR / f"ingest_{name}.json"


def read_marker(name: str) -> dict | None:
    p = marker_path(name)
    return json.loads(p.read_text()) if p.exists() else None


def table_dir(table: str) -> Path:
    _, ns, tbl = table.split(".")
    return config.WAREHOUSE_DIR / ns / tbl


def current_snapshot(spark, table: str) -> int | None:
    if not spark.catalog.tableExists(table):
        return None
    rows = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()
    return rows[0][0] if rows else None


# ---------------------------------------------------------------- stats
def dir_bytes(path: Path, suffix: str | None = None) -> tuple[int, int]:
    n = b = 0
    for f in path.rglob("*"):
        if f.is_file() and (suffix is None or f.name.endswith(suffix)) and not f.name.startswith("."):
            n += 1
            b += f.stat().st_size
    return n, b


def table_stats(spark, table: str) -> dict:
    row = spark.sql(
        f"SELECT count(*) AS files, sum(file_size_in_bytes) AS bytes, sum(record_count) AS records, "
        f"min(file_size_in_bytes) AS min_b, max(file_size_in_bytes) AS max_b FROM {table}.files"
    ).collect()[0]
    tdir = table_dir(table)
    disk_files, disk_data_bytes = dir_bytes(tdir / "data", ".parquet")
    _, meta_bytes = dir_bytes(tdir / "metadata")
    return {
        "data_files": int(row.files),
        "data_bytes": int(row.bytes),
        "records": int(row.records),
        "avg_file_bytes": int(row.bytes / max(row.files, 1)),
        "min_file_bytes": int(row.min_b or 0),
        "max_file_bytes": int(row.max_b or 0),
        "disk_parquet_files": disk_files,
        "disk_data_bytes": disk_data_bytes,
        "metadata_bytes": meta_bytes,
    }


def snapshot_files(spark, table: str) -> list[str]:
    """Data files in the current snapshot (what a reader must open)."""
    return [r[0].replace("file:", "", 1) for r in spark.sql(f"SELECT file_path FROM {table}.files").collect()]


# ---------------------------------------------------------------- writes
def read_raw(spark, raw_dir: Path | None = None):
    raw = Path(raw_dir or config.RAW_DIR)
    return (
        spark.read.option("header", True)
        .option("escape", '"')  # RFC 4180: quotes inside fields are doubled
        .option("timestampFormat", "yyyy-MM-dd HH:mm:ss[.SSSSSS]")
        .schema(EVENTS_SCHEMA)
        .csv(str(raw / "events"))
    )


def ensure_namespace(spark) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {config.CATALOG}.{config.NAMESPACE}")


def ensure_dim(spark, raw_dir: Path | None = None) -> None:
    ensure_namespace(spark)
    raw = Path(raw_dir or config.RAW_DIR)
    df = spark.read.option("header", True).schema(DIM_SCHEMA).csv(str(raw / "dim_tenant"))
    df.coalesce(1).writeTo(config.DIM_TABLE).tableProperty("write.parquet.compression-codec", "zstd") \
        .using("iceberg").createOrReplace()


def _props(lay: Layout, codec: str | None = None) -> dict[str, str]:
    props = {
        "format-version": "2",
        "write.parquet.compression-codec": codec or lay.codec,
        "write.target-file-size-bytes": str(lay.target_file_mb * config.MB),
        "write.parquet.row-group-size-bytes": str(lay.row_group_mb * config.MB),
    }
    if lay.distribution == "random":
        # No clustering: every task keeps one open file per partition it sees.
        props["write.distribution-mode"] = "none"
        props["write.spark.fanout.enabled"] = "true"
    props.update(lay.extra_props)
    return props


def write_layout(spark, lay: Layout, raw_dir: Path | None = None) -> float:
    """(Re)create the table for ``lay`` and load the raw data into it. Returns seconds."""
    ensure_namespace(spark)
    spark.sql(f"DROP TABLE IF EXISTS {lay.table} PURGE")
    shutil.rmtree(table_dir(lay.table), ignore_errors=True)
    props = ", ".join(f"'{k}'='{v}'" for k, v in _props(lay).items())
    spark.sql(f"CREATE TABLE {lay.table} ({EVENTS_SCHEMA}) USING iceberg "
              f"PARTITIONED BY (days(event_ts)) TBLPROPERTIES ({props})")
    if lay.distribution == "hash":
        order = f" LOCALLY ORDERED BY {', '.join(lay.local_sort)}" if lay.local_sort else ""
        spark.sql(f"ALTER TABLE {lay.table} WRITE DISTRIBUTED BY PARTITION{order}")

    df = read_raw(spark, raw_dir)
    if lay.distribution == "random":
        df = df.repartition(lay.random_tasks)
    t0 = time.time()
    df.writeTo(lay.table).append()
    return time.time() - t0


def rewrite_layout(spark, lay: Layout) -> float:
    """Iceberg table maintenance: rewrite_data_files + expire_snapshots. Returns seconds."""
    assert lay.rewrite_strategy
    _, ns, tbl = lay.table.split(".")
    tuned = {
        "write.parquet.compression-codec": "zstd",
        "write.target-file-size-bytes": str(512 * config.MB),
        "write.parquet.row-group-size-bytes": str(8 * config.MB),
    }
    props = ", ".join(f"'{k}'='{v}'" for k, v in tuned.items())
    spark.sql(f"ALTER TABLE {lay.table} SET TBLPROPERTIES ({props})")
    t0 = time.time()
    args = [f"table => '{ns}.{tbl}'", f"strategy => '{lay.rewrite_strategy}'",
            "options => map('rewrite-all', 'true', 'max-concurrent-file-group-rewrites', '8')"]
    if lay.rewrite_sort_order:
        args.insert(2, f"sort_order => '{lay.rewrite_sort_order}'")
    res = spark.sql(f"CALL {config.CATALOG}.system.rewrite_data_files({', '.join(args)})").collect()[0]
    print(f"[compact] {lay.name}: rewrote {res[0]} files into {res[1]} files")
    # Drop the pre-compaction snapshot so its files are physically deleted.
    cutoff = (datetime.now(timezone.utc) + timedelta(seconds=1)).strftime("%Y-%m-%d %H:%M:%S")
    time.sleep(1.5)
    spark.sql(f"CALL {config.CATALOG}.system.expire_snapshots(table => '{ns}.{tbl}', "
              f"older_than => TIMESTAMP '{cutoff}', retain_last => 1)")
    return time.time() - t0


def _record(spark, lay: Layout, kind: str, fp: str, extra: dict, manifest: dict) -> dict:
    stats = table_stats(spark, lay.table)
    assert stats["records"] == manifest["spec"]["rows"], (stats["records"], manifest["spec"]["rows"])
    config.STATE_DIR.mkdir(parents=True, exist_ok=True)
    (config.STATE_DIR / f"files_{lay.name}.json").write_text(json.dumps(snapshot_files(spark, lay.table)))
    out = {
        "layout": lay.name,
        "table": lay.table,
        "fingerprint": fp,
        "snapshot_id": current_snapshot(spark, lay.table),
        "stats": stats,
        **extra,
        "finished_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    marker = config.STATE_DIR / f"{kind}_{lay.name}.json"
    tmp = marker.with_suffix(".tmp")
    tmp.write_text(json.dumps(out, indent=2))
    tmp.replace(marker)
    print(f"[{kind}] {lay.name}: {stats['data_files']} files, {stats['data_bytes'] / 1e6:.1f} MB")
    return out


def _with_spark(spark, app):
    if spark is not None:
        return spark, False
    from .spark import get_spark
    return get_spark(app), True


def ingest(name: str, force: bool = False, raw_dir: Path | None = None, spark=None) -> dict:
    """Write the raw data into this layout's table (initial write only)."""
    lay = config.layout(name)
    manifest = raw_manifest(raw_dir)
    fp = fingerprint(lay, manifest)
    spark, own = _with_spark(spark, f"ingest-{name}")
    try:
        marker = read_marker(name)
        snap = current_snapshot(spark, lay.table)
        cpath = config.STATE_DIR / f"compact_{name}.json"
        cmark = json.loads(cpath.read_text()) if cpath.exists() else None
        # Untouched since our write, or since the compaction that followed our write.
        compacted_ok = bool(marker and marker.get("fingerprint") == fp
                            and should_skip(cmark, f"{fp}:{marker.get('snapshot_id')}", snap))
        if not force and (should_skip(marker, fp, snap) or compacted_ok):
            print(f"[ingest] {name}: up to date (snapshot {snap}), skipping")
            return {**marker, "skipped": True}
        if not spark.catalog.tableExists(config.DIM_TABLE):
            ensure_dim(spark, raw_dir)
        write_s = write_layout(spark, lay, raw_dir)
        print(f"[ingest] {name}: wrote in {write_s:.1f}s")
        (config.STATE_DIR / f"compact_{name}.json").unlink(missing_ok=True)
        return _record(spark, lay, "ingest", fp, {"write_seconds": round(write_s, 2)}, manifest)
    finally:
        if own:
            spark.stop()


def compact(name: str, force: bool = False, raw_dir: Path | None = None, spark=None) -> dict | None:
    """Run Iceberg maintenance for layouts that define it. Idempotent on the ingest snapshot."""
    lay = config.layout(name)
    if not lay.rewrite_strategy:
        print(f"[compact] {name}: no maintenance defined for this layout")
        return None
    manifest = raw_manifest(raw_dir)
    ingested = read_marker(name)
    if not ingested:
        raise SystemExit(f"[compact] {name}: not ingested yet")
    fp = f"{ingested['fingerprint']}:{ingested['snapshot_id']}"
    spark, own = _with_spark(spark, f"compact-{name}")
    try:
        prev_path = config.STATE_DIR / f"compact_{name}.json"
        prev = json.loads(prev_path.read_text()) if prev_path.exists() else None
        if not force and should_skip(prev, fp, current_snapshot(spark, lay.table)):
            print(f"[compact] {name}: already compacted (snapshot {prev['snapshot_id']}), skipping")
            return {**prev, "skipped": True}
        rewrite_s = rewrite_layout(spark, lay)
        print(f"[compact] {name}: rewrite_data_files + expire_snapshots in {rewrite_s:.1f}s")
        return _record(spark, lay, "compact", fp, {"rewrite_seconds": round(rewrite_s, 2),
                                                   "stats_before": ingested["stats"]}, manifest)
    finally:
        if own:
            spark.stop()


def layout_state(name: str) -> dict | None:
    """Final state of a layout = compact marker if it has one, else the ingest marker."""
    ing = read_marker(name)
    if ing is None:
        return None
    cp = config.STATE_DIR / f"compact_{name}.json"
    out = dict(ing)
    if cp.exists():
        c = json.loads(cp.read_text())
        out.update(stats=c["stats"], snapshot_id=c["snapshot_id"], rewrite_seconds=c["rewrite_seconds"],
                   stats_before_rewrite=c["stats_before"])
    return out


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description="Write the raw data under one or more Iceberg layouts")
    p.add_argument("layouts", nargs="*", default=[lay.name for lay in config.LAYOUTS])
    p.add_argument("--force", action="store_true")
    p.add_argument("--no-compact", action="store_true")
    a = p.parse_args(argv)
    from .spark import get_spark
    spark = get_spark("ingest")
    try:
        for name in a.layouts:
            ingest(name, force=a.force, spark=spark)
            if not a.no_compact:
                compact(name, force=a.force, spark=spark)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
