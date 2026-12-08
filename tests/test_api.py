import json

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def client(tmp_path, results, monkeypatch):
    p = tmp_path / "results.json"
    p.write_text(json.dumps(results))
    import api.main as m
    monkeypatch.setattr(m, "RESULTS_PATH", p)
    return TestClient(m.app)


def test_layouts_and_results(client, results):
    r = client.get("/layouts")
    assert r.status_code == 200
    assert [x["name"] for x in r.json()] == [x["name"] for x in results["layouts"]]
    assert client.get("/layouts/zstd").json()["name"] == "zstd"
    assert client.get("/layouts/nope").status_code == 404
    assert client.get("/results").json()["baseline"] == "naive_snappy"


def test_recommend_endpoint(client):
    r = client.get("/recommend", params={"query_profile": "point:0.9,range:0.1", "storage_weight": 0,
                                         "engine": "duckdb"})
    assert r.status_code == 200 and r.json()["recommended"] == "zstd_sorted"
    assert client.get("/recommend", params={"query_profile": "bogus:1"}).status_code == 422
    assert client.get("/recommend", params={"storage_weight": 2}).status_code == 422
