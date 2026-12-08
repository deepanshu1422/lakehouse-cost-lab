"""End-to-end on a tiny dataset: generate -> ingest -> compact -> bench -> report.

Needs Java 17 + pyspark (and network once, to fetch the Iceberg runtime jar).
Run with `pytest -m spark`; CI runs it on every push.
"""
import json
import shutil

import pytest

pytestmark = pytest.mark.spark
pyspark = pytest.importorskip("pyspark")

LAYOUTS = ["naive_snappy", "zstd_sorted", "compacted"]


@pytest.fixture(scope="module")
def java():
    from lcl.spark import _ensure_java
    _ensure_java()
    if not shutil.which("java"):
        pytest.skip("no JVM")


def test_tiny_pipeline_end_to_end(lcl_home, java):
    from lcl import benchmark, config, report
    from lcl.generate import GenSpec, generate
    from lcl.ingest import compact, ingest
    from lcl.spark import get_spark

    rows = 20_000
    generate(GenSpec(rows=rows, days=3, seed=3, chunk_rows=10_000), workers=1)
    spark = get_spark("test", cores="2", memory="2g")
    try:
        for name in LAYOUTS:
            out = ingest(name, spark=spark)
            assert out["stats"]["records"] == rows
            compact(name, spark=spark)
        # naive writes one file per (task, day): the small-files problem is real
        naive = json.loads((config.STATE_DIR / "ingest_naive_snappy.json").read_text())
        compacted = json.loads((config.STATE_DIR / "compact_compacted.json").read_text())
        assert compacted["stats"]["data_files"] < naive["stats"]["data_files"]
        assert compacted["stats"]["data_bytes"] < naive["stats"]["data_bytes"]
        # idempotency: a second run (Airflow retry) is a no-op, also after compaction
        assert ingest("zstd_sorted", spark=spark).get("skipped")
        assert ingest("compacted", spark=spark).get("skipped")
        assert compact("compacted", spark=spark).get("skipped")
    finally:
        spark.stop()

    res = benchmark.run(LAYOUTS, repeats=1)
    for engine in res["engines"].values():
        assert all(engine["consistent"].values())  # every layout returns the same answers
    report.main()
    out = json.loads((config.RESULTS_DIR / "results.json").read_text())
    assert {x["name"] for x in out["layouts"]} == set(LAYOUTS)
    assert (config.RESULTS_DIR / "report.md").read_text().startswith("# Lakehouse Cost Lab")
