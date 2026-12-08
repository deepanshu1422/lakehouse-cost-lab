import { useEffect, useMemo, useState } from "react";
import data from "./data/results.json";
import type { Engine, LayoutResult, QueryId, Results } from "./types";
import { Architecture } from "./Architecture";
import { PROFILES, Profile, recommend, TIE_PCT } from "./recommend";

const res = data as unknown as Results;
const base = res.layouts.find((l) => l.name === res.baseline)!;

const mb = (b: number) => b / 1e6;
const fmtMB = (b: number) => (mb(b) >= 1000 ? `${(b / 1e9).toFixed(2)} GB` : `${mb(b).toFixed(mb(b) < 10 ? 2 : 0)} MB`);
const fmtInt = (n: number) => n.toLocaleString("en-US");
const fmtMs = (ms: number) => (ms >= 1000 ? `${(ms / 1000).toFixed(2)} s` : `${ms.toFixed(ms < 10 ? 1 : 0)} ms`);
const fmtX = (x: number) => `${x >= 10 ? x.toFixed(0) : x.toFixed(1)}×`;
const usd = (n: number) => `$${fmtInt(Math.round(n))}`;

/* ------------------------------------------------------------- theme */
function useTheme() {
  const [theme, setTheme] = useState<"light" | "dark" | null>(() => {
    try {
      return (localStorage.getItem("lcl-theme") as "light" | "dark" | null) ?? null;
    } catch {
      return null;
    }
  });
  useEffect(() => {
    const root = document.documentElement;
    if (theme) root.setAttribute("data-theme", theme);
    else root.removeAttribute("data-theme");
    try {
      if (theme) localStorage.setItem("lcl-theme", theme);
    } catch {
      /* storage blocked: fine */
    }
  }, [theme]);
  const effective = theme ?? (window.matchMedia?.("(prefers-color-scheme: dark)").matches ? "dark" : "light");
  return { effective, toggle: () => setTheme(effective === "dark" ? "light" : "dark") };
}

/* ------------------------------------------------------------- charts */
interface BarRow {
  key: string;
  label: string;
  value: number;
  text: string;
  note?: string;
  muted?: boolean;
  best?: boolean;
}

function HBars({ rows, log = false, caption }: { rows: BarRow[]; log?: boolean; caption?: string }) {
  const max = Math.max(...rows.map((r) => r.value));
  const min = Math.min(...rows.map((r) => r.value));
  const scale = (v: number) => {
    if (!log) return (v / max) * 100;
    const lo = Math.log10(Math.max(1, min / 2));
    return ((Math.log10(v) - lo) / (Math.log10(max) - lo)) * 100;
  };
  return (
    <figure className="hbars">
      {rows.map((r) => (
        <div className="hbar-row" key={r.key} title={`${r.label}: ${r.text}${r.note ? ` (${r.note})` : ""}`}>
          <div className="hbar-label">{r.label}</div>
          <div className="hbar-track">
            <div className={`hbar-fill${r.muted ? " muted" : ""}${r.best ? " best" : ""}`}
              style={{ width: `calc((100% - 132px) * ${Math.max(1.5, scale(r.value)) / 100})` }} />
            <span className="hbar-value">
              {r.text}
              {r.note && <span className="hbar-note"> · {r.note}</span>}
            </span>
          </div>
        </div>
      ))}
      {caption && <figcaption>{caption}</figcaption>}
    </figure>
  );
}

/* ------------------------------------------------------------- sections */
function Headline() {
  const best = res.layouts.find((l) => l.name === res.headline.best_storage_layout)!;
  const tuned = res.layouts.find((l) => l.name === "compacted") ?? best;
  const fs = res.headline.fastest_layout_by_engine;
  const tiles = [
    {
      value: `${res.headline.best_storage_saved_pct}%`,
      label: "less storage",
      detail: `${fmtMB(base.stats.data_bytes)} → ${fmtMB(best.stats.data_bytes)} (${best.title.toLowerCase()})`,
    },
    {
      value: `${fmtInt(base.stats.data_files)} → ${fmtInt(tuned.stats.data_files)}`,
      label: "data files after compaction",
      detail: `avg file ${fmtMB(base.stats.avg_file_bytes)} → ${fmtMB(tuned.stats.avg_file_bytes)}`,
    },
    {
      value: fmtX(res.headline.fastest_geomean_speedup.spark),
      label: "faster queries on Spark",
      detail: `geomean of 5 queries, ${res.layouts.find((l) => l.name === fs.spark)!.title.toLowerCase()}`,
    },
    {
      value: fmtX(res.headline.fastest_geomean_speedup.duckdb),
      label: "faster queries on DuckDB",
      detail: `geomean of 5 queries, ${res.layouts.find((l) => l.name === fs.duckdb)!.title.toLowerCase()}`,
    },
    {
      value: usd(res.headline.s3_usd_month_saved_at_1pb),
      label: "per month at 1 PB*",
      detail: "S3 Standard storage only. Extrapolated, see below",
    },
  ];
  return (
    <section className="tiles" aria-label="Headline results">
      {tiles.map((t) => (
        <div className="tile" key={t.label}>
          <div className="tile-value">{t.value}</div>
          <div className="tile-label">{t.label}</div>
          <div className="tile-detail">{t.detail}</div>
        </div>
      ))}
    </section>
  );
}

function Storage() {
  const [view, setView] = useState<"chart" | "table">("chart");
  const bestBytes = Math.min(...res.layouts.map((l) => l.stats.data_bytes));
  return (
    <section id="storage" className="card">
      <div className="card-head">
        <div>
          <h2>Storage per layout</h2>
          <p className="muted">Same {fmtInt(res.dataset.rows)} rows in every table. Bytes are the Parquet data files in the
            current Iceberg snapshot (old snapshots expired), checked against the filesystem.</p>
        </div>
        <Seg value={view} onChange={setView} options={[["chart", "Chart"], ["table", "Table"]]} />
      </div>
      {view === "chart" ? (
        <div className="grid-2">
          <div>
            <h3>Bytes on disk</h3>
            <HBars rows={res.layouts.map((l) => ({
              key: l.name, label: l.title, value: l.stats.data_bytes, text: fmtMB(l.stats.data_bytes),
              note: l.name === res.baseline ? "baseline" : `−${l.storage_saved_pct}%`,
              muted: l.name === res.baseline, best: l.stats.data_bytes === bestBytes,
            }))} />
          </div>
          <div>
            <h3>Data files</h3>
            <HBars log rows={res.layouts.map((l) => ({
              key: l.name, label: l.title, value: l.stats.data_files, text: fmtInt(l.stats.data_files),
              note: `avg ${fmtMB(l.stats.avg_file_bytes)}`, muted: l.name === res.baseline,
            }))} caption="Log scale, so hundreds and thousands of files stay comparable." />
          </div>
        </div>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr><th>Layout</th><th>Files</th><th>Avg file</th><th>Data</th><th>Saved</th><th>vs CSV</th><th>Write</th><th>Rewrite</th></tr>
            </thead>
            <tbody>
              {res.layouts.map((l) => (
                <tr key={l.name}>
                  <td>{l.title}</td>
                  <td>{fmtInt(l.stats.data_files)}</td>
                  <td>{fmtMB(l.stats.avg_file_bytes)}</td>
                  <td>{fmtMB(l.stats.data_bytes)}</td>
                  <td>{l.storage_saved_pct}%</td>
                  <td>{l.compression_ratio_vs_raw_csv}× smaller</td>
                  <td>{l.write_seconds?.toFixed(0)} s</td>
                  <td>{l.rewrite_seconds ? `${l.rewrite_seconds.toFixed(0)} s` : "–"}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      <p className="muted small">Raw input: {fmtMB(res.dataset.raw_csv_bytes)} of CSV in {res.dataset.raw_files} files.
        Write/rewrite times are wall-clock Spark job times on the benchmark machine.</p>
    </section>
  );
}

function Seg<T extends string>({ value, onChange, options }: { value: T; onChange: (v: T) => void; options: [T, string][] }) {
  return (
    <div className="seg" role="tablist">
      {options.map(([v, label]) => (
        <button key={v} role="tab" aria-selected={value === v} className={value === v ? "on" : ""} onClick={() => onChange(v)}>
          {label}
        </button>
      ))}
    </div>
  );
}

function Latency() {
  const [engine, setEngine] = useState<Engine>("spark");
  const [view, setView] = useState<"chart" | "table">("chart");
  const src = res.benchmark.engines[engine].source;
  return (
    <section id="latency" className="card">
      <div className="card-head">
        <div>
          <h2>Query latency</h2>
          <p className="muted">Median of {res.benchmark.repeats} timed runs after {res.benchmark.warmup_runs} warm-up, per
            query and layout. Every layout returned identical results for every query (checked by hashing the rows).</p>
        </div>
        <div className="controls">
          <Seg value={engine} onChange={setEngine} options={[["spark", "Spark"], ["duckdb", "DuckDB"]]} />
          <Seg value={view} onChange={setView} options={[["chart", "Chart"], ["table", "Table"]]} />
        </div>
      </div>
      <p className="muted small">Reader: {engine === "spark" ? "Spark 3.5 + Iceberg SparkCatalog" : `DuckDB ${res.environment.duckdb} via ${src}`}.</p>
      {view === "chart" ? (
        <div className="grid-q">
          {res.queries.map((q) => {
            const fastest = Math.min(...res.layouts.map((l) => l.latency[engine][q.id]));
            return (
              <div key={q.id} className="qcard">
                <h3><span className="qid">{q.id}</span> {q.name}</h3>
                <p className="muted small">{q.description}</p>
                <HBars rows={res.layouts.map((l) => ({
                  key: l.name, label: l.title, value: l.latency[engine][q.id], text: fmtMs(l.latency[engine][q.id]),
                  note: l.name === res.baseline ? "baseline" : fmtX(l.speedup[engine][q.id]),
                  muted: l.name === res.baseline, best: l.latency[engine][q.id] === fastest,
                }))} />
                <details>
                  <summary>SQL</summary>
                  <pre>{engine === "spark" ? q.spark_sql : q.duckdb_sql}</pre>
                </details>
              </div>
            );
          })}
        </div>
      ) : (
        <div className="table-wrap">
          <table>
            <thead>
              <tr><th>Layout</th>{res.queries.map((q) => <th key={q.id} title={q.name}>{q.id}</th>)}<th>Geomean speedup</th></tr>
            </thead>
            <tbody>
              {res.layouts.map((l) => (
                <tr key={l.name}>
                  <td>{l.title}</td>
                  {res.queries.map((q) => (
                    <td key={q.id}>{fmtMs(l.latency[engine][q.id as QueryId])} <span className="muted">({fmtX(l.speedup[engine][q.id])})</span></td>
                  ))}
                  <td><b>{fmtX(l.speedup[engine].geomean)}</b></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </section>
  );
}

const PRESETS: Record<string, Record<Profile, number>> = {
  "Tenant dashboards": { point: 50, range: 30, join: 20, scan: 0, topn: 0 },
  "Ad-hoc analysts": { point: 0, range: 10, join: 20, scan: 40, topn: 30 },
  "ML feature scans": { point: 0, range: 40, join: 0, scan: 60, topn: 0 },
  "Support lookups": { point: 80, range: 20, join: 0, scan: 0, topn: 0 },
};
const PROFILE_LABEL: Record<Profile, string> = {
  point: "Point filter (q1)", range: "Time range (q2)", scan: "Full aggregate (q3)", topn: "Top-N JSON (q4)", join: "Dimension join (q5)",
};

function Recommender() {
  const [weights, setWeights] = useState<Record<Profile, number>>(PRESETS["Tenant dashboards"]);
  const [storageWeight, setStorageWeight] = useState(30);
  const [engine, setEngine] = useState<Engine>("spark");
  const [ingest, setIngest] = useState<"batch" | "streaming">("batch");
  const out = useMemo(() => recommend(res, weights, storageWeight / 100, engine, ingest), [weights, storageWeight, engine, ingest]);
  const order: Profile[] = ["point", "range", "scan", "topn", "join"];
  return (
    <section id="recommend" className="card">
      <div className="card-head">
        <div>
          <h2>Layout recommender</h2>
          <p className="muted">Describe a workload; the recommender scores every layout with the measured numbers above.
            Same logic as the API's <code>/recommend</code> endpoint.</p>
        </div>
      </div>
      <div className="grid-2 rec">
        <div>
          <div className="presets">
            {Object.keys(PRESETS).map((p) => (
              <button key={p} className="chip" onClick={() => setWeights(PRESETS[p])}>{p}</button>
            ))}
          </div>
          {order.map((p) => (
            <label key={p} className="slider">
              <span>{PROFILE_LABEL[p]}</span>
              <input type="range" min={0} max={100} value={weights[p]}
                onChange={(e) => setWeights({ ...weights, [p]: Number(e.target.value) })} />
              <output>{weights[p]}</output>
            </label>
          ))}
          <label className="slider">
            <span>Storage cost matters</span>
            <input type="range" min={0} max={100} value={storageWeight} onChange={(e) => setStorageWeight(Number(e.target.value))} />
            <output>{storageWeight}%</output>
          </label>
          <div className="controls">
            <Seg value={engine} onChange={setEngine} options={[["spark", "Spark"], ["duckdb", "DuckDB"]]} />
            <Seg value={ingest} onChange={setIngest} options={[["batch", "Batch ingest"], ["streaming", "Streaming ingest"]]} />
          </div>
        </div>
        <div className="rec-out" aria-live="polite">
          {out ? (
            <>
              <div className="rec-pick">
                <div className="muted small">Recommended</div>
                <div className="rec-title">{out.pick.layout.title}</div>
                <div>{fmtX(out.pick.speedup)} faster than naive for this mix ({fmtMs(out.pick.expectedMs)} vs {fmtMs(out.baseMs)} expected per query), {out.pick.layout.storage_saved_pct}% less storage.</div>
                {out.tied.length > 1 && (
                  <div className="muted small">Within {TIE_PCT}% of {out.tied.filter((t) => t !== out.pick).map((t) => t.layout.title).join(", ")}: picked the cheapest to build ({out.pick.buildSeconds.toFixed(0)} s write + maintenance).</div>
                )}
                {ingest === "streaming" && <div className="muted small">Streaming appends cannot be sorted at write time, so only append layouts (optionally compacted on a schedule) are considered.</div>}
              </div>
              <HBars rows={out.ranking.map((r) => ({
                key: r.layout.name, label: r.layout.title, value: r.score, text: r.score.toFixed(2),
                note: `${fmtX(r.speedup)} speed`, best: r === out.pick, muted: r.layout.name === res.baseline,
              }))} caption="Score = speedup^(1−w) × storage ratio^w, both vs naive. Higher is better." />
            </>
          ) : (
            <p className="muted">Give at least one query type a weight.</p>
          )}
        </div>
      </div>
    </section>
  );
}

function Extrapolation() {
  return (
    <section id="cost" className="card">
      <h2>What it would mean at 1 PB</h2>
      <p className="muted">Extrapolation, not a measurement: assume the naive table is 1 PB and every other layout keeps
        the byte ratio measured here.</p>
      <div className="table-wrap">
        <table>
          <thead><tr><th>Layout</th><th>Size if naive = 1 PB</th><th>S3 Standard $/month</th><th>Saved $/month</th><th>Saved $/year</th></tr></thead>
          <tbody>
            {res.layouts.map((l) => (
              <tr key={l.name}>
                <td>{l.title}</td>
                <td>{fmtInt(l.extrapolation_1pb.tb)} TB</td>
                <td>{usd(l.extrapolation_1pb.s3_usd_month)}</td>
                <td>{l.extrapolation_1pb.s3_usd_month_saved ? usd(l.extrapolation_1pb.s3_usd_month_saved) : "–"}</td>
                <td>{l.extrapolation_1pb.s3_usd_month_saved ? usd(l.extrapolation_1pb.s3_usd_month_saved * 12) : "–"}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
      <p className="muted small">{res.pricing_note} Fewer, larger files also cut S3 GET/LIST requests and query
        planning time, which this estimate leaves out.</p>
    </section>
  );
}

function HowItWorks() {
  const items: [string, string][] = [
    ["Same data, six layouts", "A seeded generator writes 25M skewed clickstream events (Zipf tenants and users, diurnal traffic, a JSON payload column) as CSV. A PySpark job loads the identical rows into six Iceberg tables that differ only in physical layout."],
    ["Codec", "zstd vs snappy on the same small files isolates what the codec alone buys: 29% fewer bytes here, but slower decoding made queries on the small-files table slower. Codec helps storage; layout is what makes queries fast."],
    ["File sizing", "The naive write mimics many writers appending at once: 240 tasks each drop a file into each of 30 day partitions. Clustering rows by partition before the write gives one file per day. Fewer files means less per-file footprint (footers, dictionaries, per-file compression restarts) and far less open/plan overhead at read time."],
    ["Sort order", "Sorting by (tenant_id, event_ts) inside each day puts similar values next to each other, so dictionary and run-length encoding shrink the data further, and Parquet min/max stats let readers skip row groups for a tenant filter."],
    ["Compaction", "Most real tables are already badly laid out. rewrite_data_files (sort strategy, zstd) followed by expire_snapshots repairs the naive table in place, without re-ingesting, and reaches the same size as writing it well up front."],
    ["Honest measurement", "Each query runs once to warm up and then N times; we report the median, keep every sample in results.json, and fail the run if any layout returns a different answer."],
  ];
  return (
    <section id="how" className="card">
      <h2>How it works</h2>
      <div className="arch-wrap"><Architecture rows={`${(res.dataset.rows / 1e6).toFixed(0)}M`} gb={(res.dataset.raw_csv_bytes / 1e9).toFixed(1)} /></div>
      <div className="how-grid">
        {items.map(([t, d]) => (
          <div key={t}><h3>{t}</h3><p>{d}</p></div>
        ))}
      </div>
    </section>
  );
}

function Method() {
  const e = res.environment;
  return (
    <section id="method" className="card">
      <h2>Setup and limitations</h2>
      <div className="grid-2">
        <ul className="plain">
          <li><b>Machine:</b> {String(e.machine)} · {e.cpus} cores · {e.memory_gb} GB RAM · local SSD</li>
          <li><b>Software:</b> Spark {e.pyspark} (local mode), Iceberg {e.iceberg}, DuckDB {e.duckdb}, pyarrow {e.pyarrow}, {String(e.java)}</li>
          <li><b>Dataset:</b> {fmtInt(res.dataset.rows)} rows, {res.dataset.days} days, seed {res.dataset.seed}, {fmtMB(res.dataset.raw_csv_bytes)} raw CSV</li>
          <li><b>Generated:</b> {new Date(res.generated_at).toUTCString()}</li>
        </ul>
        <ul className="plain">
          <li>One machine and a local filesystem, not S3: object-store latency would make the small-files penalty larger, not smaller.</li>
          <li>Spark reads use Iceberg's row-based Parquet reader: the vectorized reader crashed the JVM on this macOS arm64 build. Same reader for every layout.</li>
          <li>Warm OS page cache; the dataset fits in RAM. Cold-cache numbers would be slower across the board.</li>
          <li>File and row-group targets are scaled to a 5 GB dataset (a day partition is ~17–24 MB). At PB scale the same rules apply with 256–512 MB files.</li>
          <li>Synthetic data. Real data with higher-entropy columns compresses less; the relative ordering of layouts is the useful part.</li>
        </ul>
      </div>
    </section>
  );
}

export default function App() {
  const { effective, toggle } = useTheme();
  return (
    <>
      <header className="top">
        <div className="wrap top-inner">
          <a href="#" className="brand">Lakehouse Cost Lab</a>
          <nav>
            <a href="#storage">Storage</a>
            <a href="#latency">Latency</a>
            <a href="#recommend">Recommender</a>
            <a href="#how">How it works</a>
          </nav>
          <button className="theme" onClick={toggle} aria-label="Toggle light or dark theme">{effective === "dark" ? "Light" : "Dark"}</button>
        </div>
      </header>
      <main className="wrap">
        <section className="hero">
          <p className="eyebrow">PySpark · Apache Iceberg · DuckDB · Airflow · FastAPI</p>
          <h1>How much of a lakehouse bill is just file layout?</h1>
          <p className="lede">The same {fmtInt(res.dataset.rows)} events, written six ways into Apache Iceberg. Codec, file
            size, sort order and compaction change the bytes you pay to store and the time every query spends reading them.
            All numbers on this page were measured; the one extrapolation is labelled.</p>
        </section>
        <Headline />
        <Storage />
        <Latency />
        <Recommender />
        <Extrapolation />
        <HowItWorks />
        <Method />
      </main>
      <footer className="wrap foot">
        Built by Deepanshu Udhwani · <a href="https://github.com/deepanshu1422">github.com/deepanshu1422</a>
      </footer>
    </>
  );
}
