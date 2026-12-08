import json

import pyarrow.csv as pacsv

from lcl.generate import EVENT_TYPES, GenSpec, digest, generate, make_chunk

SPEC = GenSpec(rows=30_000, days=5, seed=11, chunk_rows=10_000)


def test_chunk_is_deterministic():
    a, b = make_chunk(SPEC, 1), make_chunk(SPEC, 1)
    assert a.equals(b)


def test_different_seed_or_chunk_differs():
    assert not make_chunk(SPEC, 0).equals(make_chunk(SPEC, 1))
    other = GenSpec(rows=SPEC.rows, days=SPEC.days, seed=12, chunk_rows=SPEC.chunk_rows)
    assert not make_chunk(SPEC, 0).equals(make_chunk(other, 0))


def test_generate_is_byte_identical_across_runs_and_worker_counts(tmp_path):
    generate(SPEC, tmp_path / "a", workers=1)
    generate(SPEC, tmp_path / "b", workers=3)
    assert digest(tmp_path / "a") == digest(tmp_path / "b")


def test_schema_and_value_ranges(tmp_path):
    generate(SPEC, tmp_path, workers=1)
    t = pacsv.read_csv(tmp_path / "events" / "part-00000.csv")
    assert t.num_rows == 10_000
    assert set(t.column("event_type").to_pylist()) <= set(EVENT_TYPES)
    ev = t.column("event_type").to_pylist()
    rev = t.column("revenue").to_pylist()
    assert all(r == 0 for e, r in zip(ev, rev) if e != "purchase")  # revenue only on purchases
    ids = t.column("event_id").to_pylist()
    assert ids == list(range(10_000))  # globally unique, chunk-offset ids
    payload = json.loads(t.column("payload")[0].as_py())
    assert {"path", "ref", "session", "ab", "status"} <= payload.keys()
    days = {d.isoformat() for d in t.column("event_date").to_pylist()}
    assert days <= {f"2026-10-0{i}" for i in range(1, 6)}


def test_generate_is_idempotent(tmp_path):
    m1 = generate(SPEC, tmp_path, workers=1)
    before = {p: p.stat().st_mtime_ns for p in (tmp_path / "events").glob("*.csv")}
    m2 = generate(SPEC, tmp_path, workers=1)
    after = {p: p.stat().st_mtime_ns for p in (tmp_path / "events").glob("*.csv")}
    assert m1 == m2 and before == after  # second call skipped, nothing rewritten


def test_generate_resumes_after_crash_and_resets_on_new_spec(tmp_path):
    generate(SPEC, tmp_path, workers=1)
    reference = digest(tmp_path)
    (tmp_path / "_MANIFEST.json").unlink()  # simulate a crash before the manifest
    (tmp_path / "events" / "part-00002.csv").unlink()
    generate(SPEC, tmp_path, workers=1)
    assert digest(tmp_path) == reference
    smaller = GenSpec(rows=10_000, days=5, seed=11, chunk_rows=10_000)
    generate(smaller, tmp_path, workers=1)
    assert len(list((tmp_path / "events").glob("*.csv"))) == 1
