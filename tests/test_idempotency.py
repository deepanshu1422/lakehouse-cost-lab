"""Skip logic of ingest/compact (pure, no Spark)."""
from lcl import config
from lcl.ingest import fingerprint, should_skip

MANIFEST = {"spec": {"rows": 100, "days": 1, "seed": 1, "chunk_rows": 100}, "raw_bytes": 1234, "files": 1}


def test_fingerprint_changes_with_inputs():
    lay = config.layout("zstd_sorted")
    fp = fingerprint(lay, MANIFEST)
    assert fp == fingerprint(lay, dict(MANIFEST))
    assert fp != fingerprint(config.layout("zstd_tuned"), MANIFEST)
    assert fp != fingerprint(lay, {**MANIFEST, "raw_bytes": 999})


def test_should_skip_only_when_table_untouched():
    marker = {"fingerprint": "abc", "snapshot_id": 42}
    assert should_skip(marker, "abc", 42)
    assert not should_skip(marker, "abc", 43)  # someone wrote to the table since
    assert not should_skip(marker, "xyz", 42)  # inputs changed
    assert not should_skip(marker, "abc", None)  # table was dropped
    assert not should_skip(None, "abc", 42)  # never ran


def test_layout_matrix_is_consistent():
    names = [lay.name for lay in config.LAYOUTS]
    assert len(names) == len(set(names)) and config.BASELINE in names
    for lay in config.LAYOUTS:
        assert lay.distribution in {"random", "hash"}
        assert lay.codec in {"snappy", "zstd", "gzip"}
        if lay.rewrite_strategy:
            assert lay.distribution == "random"  # maintenance layouts start from the naive write
