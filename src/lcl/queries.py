"""The five benchmark queries, written once per SQL dialect.

They cover the common shapes of lakehouse traffic: a selective tenant filter, a
narrow time window, a full-table aggregate, a top-N over a JSON field and a
dimension join. ``{events}`` and ``{dim}`` are filled in per engine and layout.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Query:
    id: str
    name: str
    profile: str  # key used by the recommender's query mix
    description: str
    spark: str
    duckdb: str


_Q1 = """SELECT count(*) AS events, round(sum(revenue), 2) AS revenue, count(DISTINCT user_id) AS users
FROM {events} WHERE tenant_id = 'tenant_0042'"""

_Q2 = """SELECT event_type, count(*) AS n, round(avg(latency_ms), 3) AS avg_latency_ms
FROM {events}
WHERE event_ts >= TIMESTAMP '2026-10-15 12:00:00' AND event_ts < TIMESTAMP '2026-10-15 18:00:00'
GROUP BY event_type ORDER BY event_type"""

_Q3 = """SELECT country, count(*) AS n, round(sum(revenue), 2) AS revenue, round(avg(duration_ms), 3) AS avg_duration_ms
FROM {events} GROUP BY country ORDER BY country"""

_Q4 = """SELECT {path} AS path, count(*) AS purchases, round(sum(revenue), 2) AS revenue
FROM {events} WHERE event_type = 'purchase'
GROUP BY 1 ORDER BY purchases DESC, path LIMIT 20"""

_Q5 = """SELECT d.plan, d.region, count(*) AS events, round(sum(e.revenue), 2) AS revenue
FROM {events} e JOIN {dim} d ON e.tenant_id = d.tenant_id
WHERE e.event_ts >= TIMESTAMP '2026-10-24 00:00:00' AND d.plan = 'enterprise'
GROUP BY d.plan, d.region ORDER BY d.plan, d.region"""

QUERIES: list[Query] = [
    Query("q1", "Point filter: one tenant", "point",
          "All events of one mid-sized tenant (count, revenue, distinct users).",
          _Q1, _Q1),
    Query("q2", "Time range: 6 hours", "range",
          "Events in a 6-hour window on one day, grouped by event type.",
          _Q2, _Q2),
    Query("q3", "Full aggregate by country", "scan",
          "Scan every row: count, revenue and average duration per country.",
          _Q3, _Q3),
    Query("q4", "Top-N over JSON payload", "topn",
          "Top 20 page paths by purchases, parsing the JSON payload column.",
          _Q4.replace("{path}", "get_json_object(payload, '$.path')"),
          _Q4.replace("{path}", "json_extract_string(payload, '$.path')")),
    Query("q5", "Join with tenant dimension", "join",
          "Last 7 days of events joined to the tenant table, enterprise plans only.",
          _Q5, _Q5),
]

QUERY_BY_ID = {q.id: q for q in QUERIES}
PROFILES = sorted({q.profile for q in QUERIES})


def normalise(rows) -> list[tuple]:
    """Make result rows comparable across engines and layouts."""
    out = []
    for r in rows:
        vals = []
        for v in tuple(r):
            if isinstance(v, float):
                vals.append(f"{v:.6g}")
            elif hasattr(v, "__float__") and not isinstance(v, (int, bool)):
                vals.append(f"{float(v):.6g}")  # Decimal from Spark
            else:
                vals.append(v)
        out.append(tuple(vals))
    return out
