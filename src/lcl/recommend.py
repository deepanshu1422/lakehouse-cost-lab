"""Pick a table layout for a workload, using the measured benchmark numbers.

Input is a query mix such as ``point:0.6,range:0.3,scan:0.1`` (or a preset name),
a weight for how much storage cost matters relative to latency, the engine, and
how data arrives. Each layout gets:

    expected_ms   = sum(weight[p] * median_ms(layout, query with profile p))
    speedup       = expected_ms(baseline) / expected_ms(layout)
    storage_ratio = bytes(baseline) / bytes(layout)
    score         = speedup ** (1 - storage_weight) * storage_ratio ** storage_weight

Layouts within ``TIE_PCT`` of the best score are treated as a tie and the one
that is cheapest to produce (write + maintenance seconds) wins, because compute
spent on layout is also cost.
"""
from __future__ import annotations

from dataclasses import dataclass

from .queries import PROFILES, QUERIES

PRESETS: dict[str, dict[str, float]] = {
    "dashboard": {"point": 0.5, "range": 0.3, "join": 0.2},  # per-tenant BI dashboards
    "adhoc": {"scan": 0.4, "topn": 0.3, "join": 0.2, "range": 0.1},  # analysts exploring
    "ml_features": {"scan": 0.6, "range": 0.4},  # wide periodic scans
    "support_lookup": {"point": 0.8, "range": 0.2},  # look up one customer
    "balanced": {p: 1.0 for p in PROFILES},
}
TIE_PCT = 3.0
INGEST_MODES = ("batch", "streaming")


class ProfileError(ValueError):
    pass


def parse_profile(spec: str | None) -> dict[str, float]:
    """``"point:0.6,scan:0.4"`` or a preset name -> normalised weights over PROFILES."""
    spec = (spec or "balanced").strip()
    if spec in PRESETS:
        raw = dict(PRESETS[spec])
    else:
        raw = {}
        for part in filter(None, (x.strip() for x in spec.split(","))):
            key, _, val = part.partition(":")
            key = key.strip().lower()
            if key not in PROFILES:
                raise ProfileError(f"unknown query kind {key!r}; use {PROFILES} or a preset {sorted(PRESETS)}")
            try:
                w = float(val) if val else 1.0
            except ValueError as exc:
                raise ProfileError(f"weight for {key!r} is not a number: {val!r}") from exc
            if w < 0:
                raise ProfileError(f"weight for {key!r} must be >= 0")
            raw[key] = raw.get(key, 0.0) + w
    total = sum(raw.values())
    if total <= 0:
        raise ProfileError("query profile needs at least one positive weight")
    return {p: raw.get(p, 0.0) / total for p in PROFILES}


@dataclass
class Choice:
    layout: str
    title: str
    score: float
    speedup: float
    storage_saved_pct: float
    expected_ms: float
    build_seconds: float


def recommend(results: dict, profile: str | None = None, storage_weight: float = 0.3,
              engine: str = "spark", ingest: str = "batch") -> dict:
    if not 0 <= storage_weight <= 1:
        raise ProfileError("storage_weight must be between 0 and 1")
    if ingest not in INGEST_MODES:
        raise ProfileError(f"ingest must be one of {INGEST_MODES}")
    weights = parse_profile(profile)
    layouts = [x for x in results["layouts"] if engine in x.get("latency", {})]
    if not layouts:
        raise ProfileError(f"no measurements for engine {engine!r}")
    by_profile = {q.profile: q.id for q in QUERIES}

    def expected(x: dict) -> float:
        return sum(w * x["latency"][engine][by_profile[p]] for p, w in weights.items() if w)

    base = next(x for x in layouts if x["name"] == results["baseline"])
    base_ms, base_bytes = expected(base), base["stats"]["data_bytes"]

    candidates = layouts
    if ingest == "streaming":
        # Small frequent appends cannot be sorted or sized at write time: the only
        # options are the raw append layouts or append + scheduled maintenance.
        candidates = [x for x in layouts if x["config"]["distribution"] == "random"]

    choices = []
    for x in candidates:
        ms = expected(x)
        speedup = base_ms / ms
        storage_ratio = base_bytes / x["stats"]["data_bytes"]
        choices.append(Choice(
            layout=x["name"], title=x["title"],
            score=round(speedup ** (1 - storage_weight) * storage_ratio ** storage_weight, 3),
            speedup=round(speedup, 2), storage_saved_pct=x["storage_saved_pct"], expected_ms=round(ms, 1),
            build_seconds=round((x.get("write_seconds") or 0) + (x.get("rewrite_seconds") or 0), 1),
        ))
    choices.sort(key=lambda c: c.score, reverse=True)
    top = choices[0].score
    tied = [c for c in choices if c.score >= top * (1 - TIE_PCT / 100)]
    pick = min(tied, key=lambda c: c.build_seconds)

    reasons = [f"Weighted by your mix, {pick.title} is {pick.speedup}x faster than the naive layout "
               f"({pick.expected_ms} ms vs {round(base_ms, 1)} ms expected per query on {engine}) and stores "
               f"{pick.storage_saved_pct}% fewer bytes."]
    if len(tied) > 1:
        others = ", ".join(c.layout for c in tied if c is not pick)
        reasons.append(f"Within {TIE_PCT}% of {others}; picked the one that is cheapest to build "
                       f"({pick.build_seconds}s of write + maintenance).")
    if ingest == "streaming":
        reasons.append("Streaming ingest: keep appends cheap and run rewrite_data_files on a schedule.")
    if weights.get("point", 0) + weights.get("range", 0) >= 0.6:
        reasons.append("Mostly selective filters: clustering on the filter columns lets Parquet "
                       "min/max statistics skip row groups.")
    if weights.get("scan", 0) + weights.get("topn", 0) >= 0.6:
        reasons.append("Mostly full scans: file size and codec matter most; sort order adds little.")
    return {
        "recommended": pick.layout,
        "engine": engine,
        "ingest": ingest,
        "storage_weight": storage_weight,
        "weights": {k: round(v, 3) for k, v in weights.items()},
        "reasons": reasons,
        "ranking": [c.__dict__ for c in choices],
    }
