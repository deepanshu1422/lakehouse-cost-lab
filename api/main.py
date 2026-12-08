"""FastAPI service over the benchmark results.

    uvicorn api.main:app --port 8000
    GET /health
    GET /layouts                      layout definitions + measured storage stats
    GET /layouts/{name}
    GET /results                      the full results document
    GET /queries
    GET /recommend?query_profile=point:0.6,range:0.4&storage_weight=0.3&engine=duckdb&ingest=batch
"""
from __future__ import annotations

import json
import os
from functools import lru_cache
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query

from lcl.recommend import PRESETS, ProfileError, recommend

RESULTS_PATH = Path(os.environ.get("LCL_RESULTS", Path(__file__).resolve().parents[1] / "results" / "results.json"))

app = FastAPI(title="Lakehouse Cost Lab API", version="0.1.0",
              description="Measured storage and latency per Iceberg table layout, plus a layout recommender.")


@lru_cache(maxsize=1)
def _load(path: str, mtime: float) -> dict:
    return json.loads(Path(path).read_text())


def results() -> dict:
    if not RESULTS_PATH.exists():
        raise HTTPException(503, f"no results yet at {RESULTS_PATH}; run `make bench`")
    return _load(str(RESULTS_PATH), RESULTS_PATH.stat().st_mtime)


def _summary(x: dict) -> dict:
    return {k: x[k] for k in ("name", "title", "description", "config", "stats", "storage_saved_pct",
                              "compression_ratio_vs_raw_csv", "write_seconds", "rewrite_seconds", "speedup",
                              "extrapolation_1pb")}


@app.get("/health")
def health() -> dict:
    return {"ok": True, "results": RESULTS_PATH.exists()}


@app.get("/layouts")
def layouts() -> list[dict]:
    return [_summary(x) for x in results()["layouts"]]


@app.get("/layouts/{name}")
def layout(name: str) -> dict:
    for x in results()["layouts"]:
        if x["name"] == name:
            return x
    raise HTTPException(404, f"unknown layout {name!r}")


@app.get("/results")
def all_results() -> dict:
    return results()


@app.get("/queries")
def queries() -> list[dict]:
    return results()["queries"]


@app.get("/recommend")
def get_recommendation(
    query_profile: str = Query("balanced", description=f"'point:0.6,range:0.4' or a preset: {sorted(PRESETS)}"),
    storage_weight: float = Query(0.3, ge=0, le=1, description="0 = only latency matters, 1 = only storage"),
    engine: str = Query("spark", pattern="^(spark|duckdb)$"),
    ingest: str = Query("batch", pattern="^(batch|streaming)$"),
) -> dict:
    try:
        return recommend(results(), query_profile, storage_weight, engine, ingest)
    except ProfileError as exc:
        raise HTTPException(422, str(exc)) from exc
