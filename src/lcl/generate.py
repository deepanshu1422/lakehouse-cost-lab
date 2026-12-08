"""Deterministic synthetic clickstream generator.

Writes CSV landing files (the "raw" zone) plus a small tenant dimension table.
Output is byte-for-byte reproducible for a given (seed, rows, chunk_rows, days):
every chunk draws from its own RNG stream seeded by (seed, chunk_index), so
chunks can be generated in parallel and in any order.

Distributions are skewed on purpose, like real product analytics:
  * tenants follow a Zipf law (a few huge customers, a long tail)
  * users are Zipf-distributed inside each tenant
  * traffic has a diurnal curve and a weekday/weekend dip
  * revenue is non-zero only for purchase events
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import time
from concurrent.futures import ProcessPoolExecutor
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv

from . import config

START = datetime(2026, 10, 1, tzinfo=timezone.utc)
N_TENANTS = 500
USERS_PER_TENANT = 200_000

EVENT_TYPES = ["page_view", "click", "search", "add_to_cart", "purchase", "login", "error"]
EVENT_P = [0.55, 0.25, 0.08, 0.05, 0.015, 0.03, 0.025]

COUNTRIES = ["US", "IN", "GB", "DE", "BR", "FR", "CA", "JP", "AU", "ID", "MX", "ES", "IT",
             "NL", "SG", "KR", "SE", "PL", "TR", "AE", "ZA", "NG", "AR", "PH", "VN"]
_cw = np.array([30, 18, 7, 6, 6, 5, 4, 4, 3, 3, 2.5, 2, 2, 1.5, 1.5, 1.2, 1, 1, 1, .8, .6, .5, .5, .5, .4])
COUNTRY_P = (_cw / _cw.sum()).tolist()

DEVICES = ["mobile", "desktop", "tablet", "tv"]
DEVICE_P = [0.62, 0.31, 0.05, 0.02]
OS_BY_DEVICE = {"mobile": ["android", "ios"], "desktop": ["windows", "macos", "linux"],
                "tablet": ["ios", "android"], "tv": ["tizen", "webos"]}
REFERRERS = ["direct", "google", "newsletter", "partner", "social", "ads"]
REF_P = [0.38, 0.30, 0.08, 0.06, 0.10, 0.08]
PLANS = ["free", "starter", "growth", "enterprise"]
REGIONS = ["us-east", "us-west", "eu-central", "ap-south", "ap-southeast"]


@dataclass(frozen=True)
class GenSpec:
    rows: int = 25_000_000
    days: int = 30
    seed: int = 7
    chunk_rows: int = 1_000_000

    @property
    def n_chunks(self) -> int:
        return -(-self.rows // self.chunk_rows)


def _zipf_probs(n: int, s: float) -> np.ndarray:
    w = 1.0 / np.arange(1, n + 1) ** s
    return w / w.sum()


def _hour_weights(days: int) -> np.ndarray:
    hours = np.arange(days * 24)
    hod = hours % 24
    # two-hump diurnal curve: low at 04:00 UTC, peaks around 14:00 and 20:00
    diurnal = 0.35 + 0.65 * (0.6 * np.exp(-((hod - 14) ** 2) / 18) + 0.4 * np.exp(-((hod - 20) ** 2) / 10))
    dow = (hours // 24 + START.weekday()) % 7
    weekly = np.where(dow >= 5, 0.78, 1.0)
    w = diurnal * weekly
    return w / w.sum()


def make_chunk(spec: GenSpec, chunk: int) -> pa.Table:
    rng = np.random.default_rng([spec.seed, chunk])
    lo = chunk * spec.chunk_rows
    n = min(spec.chunk_rows, spec.rows - lo)

    hour = rng.choice(spec.days * 24, size=n, p=_hour_weights(spec.days))
    micros = hour.astype(np.int64) * 3_600_000_000 + rng.integers(0, 3_600_000_000, size=n)
    ts = (np.int64(int(START.timestamp() * 1_000_000)) + micros).astype("datetime64[us]")

    tenant_idx = rng.choice(N_TENANTS, size=n, p=_zipf_probs(N_TENANTS, 1.1))
    # Zipf-ish user ids inside a tenant (heavy users show up a lot)
    user_rank = np.minimum(rng.zipf(1.3, size=n), USERS_PER_TENANT) - 1
    user_id = tenant_idx.astype(np.int64) * USERS_PER_TENANT + user_rank

    ev_idx = rng.choice(len(EVENT_TYPES), size=n, p=EVENT_P)
    country_idx = rng.choice(len(COUNTRIES), size=n, p=COUNTRY_P)
    dev_idx = rng.choice(len(DEVICES), size=n, p=DEVICE_P)
    os_pick = rng.integers(0, 6, size=n)
    ref_idx = rng.choice(len(REFERRERS), size=n, p=REF_P)

    os_names = np.array([OS_BY_DEVICE[d][k % len(OS_BY_DEVICE[d])] for d in DEVICES for k in range(6)])
    os_col = os_names[dev_idx * 6 + os_pick]

    duration = np.clip(rng.lognormal(6.2, 1.1, size=n), 1, 3_600_000).astype(np.int32)
    is_purchase = ev_idx == EVENT_TYPES.index("purchase")
    revenue = np.where(is_purchase, np.round(rng.lognormal(3.4, 0.9, size=n), 2), 0.0)
    bytes_sent = np.clip(rng.lognormal(9.5, 1.0, size=n), 200, 5_000_000).astype(np.int32)
    latency = np.round(rng.gamma(2.0, 45.0, size=n), 1).astype(np.float32)
    status = np.where(ev_idx == EVENT_TYPES.index("error"),
                      rng.choice([500, 502, 503, 404], size=n), 200).astype(np.int16)

    path_id = np.minimum(rng.zipf(1.6, size=n), 5000)
    session = (user_id * 31 + hour) % 10_000_019
    ab = rng.integers(0, 2, size=n)

    # Build the JSON payload with vectorised Arrow string kernels.
    s = lambda a: pc.cast(pa.array(a), pa.string())  # noqa: E731
    payload = pc.binary_join_element_wise(
        '{"path":"/p/', s(path_id), '","ref":"', pa.array(np.array(REFERRERS)[ref_idx]),
        '","session":"s', s(session), '","ab":"', pa.array(np.array(["A", "B"])[ab]),
        '","status":', s(status), "}", "",
    )

    tenant = pa.array(np.char.add("tenant_", np.char.zfill(tenant_idx.astype(str), 4)))
    return pa.table({
        "event_id": pa.array(np.arange(lo, lo + n, dtype=np.int64)),
        "event_ts": pa.array(ts, pa.timestamp("us")),
        "event_date": pc.cast(pa.array(ts, pa.timestamp("us")), pa.date32()),
        "tenant_id": tenant,
        "user_id": pa.array(user_id),
        "event_type": pa.array(np.array(EVENT_TYPES)[ev_idx]),
        "country": pa.array(np.array(COUNTRIES)[country_idx]),
        "device": pa.array(np.array(DEVICES)[dev_idx]),
        "os": pa.array(os_col),
        "payload": payload,
        "duration_ms": pa.array(duration),
        "revenue": pa.array(revenue),
        "bytes_sent": pa.array(bytes_sent),
        "latency_ms": pa.array(latency),
    })


def dim_tenant(seed: int) -> pa.Table:
    rng = np.random.default_rng([seed, 10**6])
    idx = np.arange(N_TENANTS)
    # bigger tenants (low rank) skew towards paid plans
    plan_p = np.stack([np.linspace(0.05, 0.55, N_TENANTS), np.linspace(0.15, 0.30, N_TENANTS),
                       np.linspace(0.30, 0.12, N_TENANTS), np.linspace(0.50, 0.03, N_TENANTS)], axis=1)
    plan_p = plan_p / plan_p.sum(axis=1, keepdims=True)
    plan = [PLANS[rng.choice(4, p=p)] for p in plan_p]
    return pa.table({
        "tenant_id": [f"tenant_{i:04d}" for i in idx],
        "plan": plan,
        "region": np.array(REGIONS)[rng.integers(0, len(REGIONS), N_TENANTS)].tolist(),
        "seats": rng.integers(3, 5000, N_TENANTS).tolist(),
    })


def _write_chunk(args: tuple[GenSpec, int, str]) -> tuple[int, int]:
    spec, chunk, out = args
    path = Path(out) / f"part-{chunk:05d}.csv"
    tmp = path.with_suffix(".csv.tmp")
    pacsv.write_csv(make_chunk(spec, chunk), tmp)
    os.replace(tmp, path)  # atomic: a crash never leaves a half-written part
    return chunk, path.stat().st_size


def generate(spec: GenSpec, out_dir: Path | None = None, workers: int | None = None, force: bool = False) -> dict:
    out_dir = Path(out_dir or config.RAW_DIR)
    events_dir = out_dir / "events"
    manifest_path = out_dir / "_MANIFEST.json"

    if manifest_path.exists() and not force:
        m = json.loads(manifest_path.read_text())
        if m.get("spec") == asdict(spec):
            print(f"[generate] raw data for {spec} already present, skipping (idempotent)")
            return m

    # Resume a crashed run only if it was for the same spec; otherwise start clean.
    spec_path = out_dir / "_SPEC.json"
    same_spec = spec_path.exists() and json.loads(spec_path.read_text()) == asdict(spec)
    events_dir.mkdir(parents=True, exist_ok=True)
    if force or not same_spec:
        manifest_path.unlink(missing_ok=True)
        for stale in events_dir.glob("*.csv*"):
            stale.unlink()
    for tmp in events_dir.glob("*.tmp"):
        tmp.unlink()
    spec_path.write_text(json.dumps(asdict(spec)))
    todo = [c for c in range(spec.n_chunks) if force or not (events_dir / f"part-{c:05d}.csv").exists()]
    t0 = time.time()
    workers = workers or max(1, min(len(todo), (os.cpu_count() or 2) - 1))
    if todo:
        with ProcessPoolExecutor(max_workers=workers) as pool:
            for chunk, size in pool.map(_write_chunk, [(spec, c, str(events_dir)) for c in todo]):
                print(f"[generate] chunk {chunk + 1}/{spec.n_chunks} -> {size / config.MB:.1f} MB")

    dim_dir = out_dir / "dim_tenant"
    dim_dir.mkdir(parents=True, exist_ok=True)
    pacsv.write_csv(dim_tenant(spec.seed), dim_dir / "dim_tenant.csv")

    files = sorted(events_dir.glob("part-*.csv"))
    manifest = {
        "spec": asdict(spec),
        "files": len(files),
        "raw_bytes": sum(f.stat().st_size for f in files),
        "seconds": round(time.time() - t0, 1),
        "generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
    }
    manifest_path.write_text(json.dumps(manifest, indent=2))
    print(f"[generate] {spec.rows:,} rows, {manifest['raw_bytes'] / 1e9:.2f} GB raw CSV in {manifest['seconds']}s")
    return manifest


def digest(out_dir: Path) -> str:
    """sha256 over all raw files, in name order (used by the determinism test)."""
    h = hashlib.sha256()
    for f in sorted(Path(out_dir).rglob("*.csv")):
        h.update(f.relative_to(out_dir).as_posix().encode())
        h.update(f.read_bytes())
    return h.hexdigest()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--rows", type=int, default=GenSpec.rows)
    p.add_argument("--days", type=int, default=GenSpec.days)
    p.add_argument("--seed", type=int, default=GenSpec.seed)
    p.add_argument("--chunk-rows", type=int, default=GenSpec.chunk_rows)
    p.add_argument("--out", type=Path, default=None)
    p.add_argument("--workers", type=int, default=None)
    p.add_argument("--force", action="store_true")
    a = p.parse_args(argv)
    generate(GenSpec(a.rows, a.days, a.seed, a.chunk_rows), a.out, a.workers, a.force)


if __name__ == "__main__":
    main()
