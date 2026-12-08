"""Shared configuration: paths, the Iceberg catalog name and the layout matrix.

Every layout is written from the *same* raw landing data, so differences in
bytes and latency come only from how the table is physically laid out.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

ROOT = Path(os.environ.get("LCL_HOME", Path(__file__).resolve().parents[2]))
DATA_DIR = Path(os.environ.get("LCL_DATA_DIR", ROOT / "data"))
RAW_DIR = DATA_DIR / "raw"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
STATE_DIR = DATA_DIR / "state"  # per-task markers + per-layout stats
RESULTS_DIR = Path(os.environ.get("LCL_RESULTS_DIR", ROOT / "results"))

CATALOG = "lab"
NAMESPACE = "db"
DIM_TABLE = f"{CATALOG}.{NAMESPACE}.dim_tenant"

MB = 1024 * 1024


@dataclass(frozen=True)
class Layout:
    name: str
    title: str
    description: str
    codec: str = "zstd"
    # How rows reach the writers.
    #   "random"  -> repartition(N) at random; every task writes every day
    #                partition (what a naive streaming / many-writer job does)
    #   "hash"    -> cluster rows by partition so one writer owns a day
    distribution: str = "hash"
    random_tasks: int = 240
    local_sort: tuple[str, ...] = ()
    target_file_mb: int = 512
    row_group_mb: int = 128
    # Post-write maintenance with Iceberg's rewrite_data_files procedure.
    rewrite_strategy: str | None = None  # "binpack" | "sort"
    rewrite_sort_order: str | None = None
    extra_props: dict[str, str] = field(default_factory=dict)

    @property
    def table(self) -> str:
        return f"{CATALOG}.{NAMESPACE}.events_{self.name}"


LAYOUTS: list[Layout] = [
    Layout(
        name="naive_snappy",
        title="Naive (snappy, small files)",
        description=(
            "Baseline. Rows arrive in random order across 240 writer tasks, each "
            "task writes a file into every day partition. Snappy codec, default "
            "Parquet settings. This is what an untuned streaming or many-writer "
            "ingest leaves behind."
        ),
        codec="snappy",
        distribution="random",
    ),
    Layout(
        name="zstd",
        title="Codec only (zstd)",
        description=(
            "Same file layout as the baseline, only the codec changes to zstd "
            "(level 3). Isolates what the codec alone buys."
        ),
        codec="zstd",
        distribution="random",
    ),
    Layout(
        name="zstd_tuned",
        title="zstd + file sizing",
        description=(
            "zstd plus hash distribution by partition, so one writer owns each "
            "day: one large file per day (target 512 MB) instead of thousands of "
            "small ones. Row groups are 8 MB so each file still has several "
            "(see README: sizes are scaled to the demo data volume)."
        ),
        codec="zstd",
        distribution="hash",
        row_group_mb=8,
    ),
    Layout(
        name="zstd_sorted",
        title="zstd + sorted (tenant, time)",
        description=(
            "zstd + file sizing + rows sorted by (tenant_id, event_ts) inside each "
            "day partition. Similar values sit next to each other, so dictionary "
            "and run-length encoding work better and Parquet min/max stats let "
            "engines skip row groups for tenant filters."
        ),
        codec="zstd",
        distribution="hash",
        local_sort=("tenant_id", "event_ts"),
        row_group_mb=8,
    ),
    Layout(
        name="compacted",
        title="Naive, then compacted",
        description=(
            "Start from the naive baseline table, then run Iceberg "
            "rewrite_data_files (sort strategy, zstd, 512 MB target) and expire "
            "old snapshots. Shows how far maintenance alone can fix an existing "
            "bad table, without re-ingesting."
        ),
        codec="snappy",  # initial write; switched to zstd before the rewrite
        distribution="random",
        rewrite_strategy="sort",
        rewrite_sort_order="tenant_id ASC NULLS LAST, event_ts ASC NULLS LAST",
    ),
    Layout(
        name="zorder",
        title="Naive, then Z-ordered",
        description=(
            "Start from the naive baseline, then rewrite with a Z-order curve on "
            "(tenant_id, event_ts). Interleaves both columns so filters on either "
            "one can skip data, at the cost of a slightly weaker sort on each."
        ),
        codec="snappy",
        distribution="random",
        rewrite_strategy="sort",
        rewrite_sort_order="zorder(tenant_id, event_ts)",
    ),
]

LAYOUT_BY_NAME = {lay.name: lay for lay in LAYOUTS}
BASELINE = "naive_snappy"


def layout(name: str) -> Layout:
    try:
        return LAYOUT_BY_NAME[name]
    except KeyError as exc:  # pragma: no cover - CLI guard
        raise SystemExit(f"unknown layout {name!r}; choose from {sorted(LAYOUT_BY_NAME)}") from exc
