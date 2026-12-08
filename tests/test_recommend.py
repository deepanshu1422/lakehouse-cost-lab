import pytest

from lcl.recommend import PRESETS, ProfileError, parse_profile, recommend


def test_parse_profile_normalises_and_accepts_presets():
    w = parse_profile("point:3,scan:1")
    assert w["point"] == pytest.approx(0.75) and w["scan"] == pytest.approx(0.25)
    assert sum(parse_profile("dashboard").values()) == pytest.approx(1)
    assert parse_profile("range") == {**{k: 0.0 for k in w}, "range": 1.0}


@pytest.mark.parametrize("bad", ["nope:1", "point:-1", "point:x", "point:0"])
def test_parse_profile_rejects_bad_input(bad):
    with pytest.raises(ProfileError):
        parse_profile(bad)


def test_point_heavy_prefers_sorted_layout(results):
    r = recommend(results, "point:0.9,range:0.1", storage_weight=0.0, engine="duckdb")
    assert r["recommended"] == "zstd_sorted"


def test_scan_heavy_prefers_cheap_to_build_layout_on_tie(results):
    # tuned and sorted are within 3% for scans; tuned is cheaper to write
    r = recommend(results, "scan:1", storage_weight=0.0, engine="duckdb")
    assert r["recommended"] == "zstd_tuned"
    assert any("cheapest to build" in x for x in r["reasons"])


def test_storage_only_picks_smallest(results):
    r = recommend(results, "balanced", storage_weight=1.0, engine="spark")
    smallest = min(results["layouts"], key=lambda x: x["stats"]["data_bytes"])
    assert r["recommended"] == smallest["name"]


def test_streaming_ingest_only_offers_append_layouts(results):
    r = recommend(results, "dashboard", engine="spark", ingest="streaming")
    allowed = {x["name"] for x in results["layouts"] if x["config"]["distribution"] == "random"}
    assert {c["layout"] for c in r["ranking"]} <= allowed
    assert r["recommended"] == "compacted"


def test_never_worse_than_baseline(results):
    for preset in PRESETS:
        r = recommend(results, preset, engine="spark")
        assert r["ranking"][0]["score"] >= 1.0


def test_unknown_engine(results):
    with pytest.raises(ProfileError):
        recommend(results, engine="trino")
