// Pipeline diagram. Colors come from CSS tokens so it follows light/dark.
const W = 980;
const H = 330;

type Box = { x: number; y: number; w: number; h: number; title: string; sub: string[]; accent?: boolean };

const makeBoxes = (rows: string, gb: string): Box[] => [
  { x: 20, y: 110, w: 130, h: 92, title: "Generator", sub: ["numpy + pyarrow", "seeded, parallel", `${rows} events`] },
  { x: 180, y: 110, w: 120, h: 92, title: "Raw zone", sub: ["CSV landing", `${gb} GB`] },
  { x: 330, y: 110, w: 150, h: 92, title: "PySpark ingest", sub: ["one job per layout", "codec, distribution,", "sort, file size"] },
  { x: 510, y: 64, w: 170, h: 184, title: "Apache Iceberg", sub: ["Hadoop catalog", "6 tables, same rows", "days(event_ts) partitions", "", "rewrite_data_files", "expire_snapshots"], accent: true },
  { x: 710, y: 64, w: 120, h: 80, title: "Benchmark", sub: ["Spark + DuckDB", "5 queries, median"] },
  { x: 710, y: 168, w: 120, h: 80, title: "results.json", sub: ["bytes, files,", "latency, $"] },
  { x: 860, y: 64, w: 100, h: 80, title: "FastAPI", sub: ["/results", "/recommend"] },
  { x: 860, y: 168, w: 100, h: 80, title: "Dashboard", sub: ["static site", "this page"] },
];

const arrows: [number, number, number, number][] = [
  [150, 156, 180, 156],
  [300, 156, 330, 156],
  [480, 156, 510, 156],
  [680, 104, 710, 104],
  [770, 144, 770, 168],
  [830, 196, 860, 112],
  [830, 208, 860, 208],
];

export function Architecture({ rows, gb }: { rows: string; gb: string }) {
  const boxes = makeBoxes(rows, gb);
  return (
    <svg className="arch" viewBox={`0 0 ${W} ${H}`} role="img"
      aria-label="Pipeline: generator to raw CSV to PySpark ingest to Iceberg tables, then benchmark with Spark and DuckDB into results.json, served by FastAPI and this dashboard. Airflow orchestrates every step.">
      <defs>
        <marker id="ah" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
          <path d="M0,0 L10,5 L0,10 z" fill="var(--text-secondary)" />
        </marker>
      </defs>
      <rect x="8" y="8" width={W - 16} height="40" rx="8" className="arch-airflow" />
      <text x={W / 2} y="33" textAnchor="middle" className="arch-airflow-text">
        Airflow DAG: generate → ingest × 6 → compact × 2 → benchmark → report   (retries, SLAs, idempotent tasks)
      </text>
      {[85, 240, 405, 595].map((x) => (
        <line key={x} x1={x} y1="48" x2={x} y2={x === 595 ? 64 : 110} className="arch-dash" />
      ))}
      {arrows.map(([x1, y1, x2, y2], i) => (
        <line key={i} x1={x1} y1={y1} x2={x2 - 2} y2={y2} className="arch-arrow" markerEnd="url(#ah)" />
      ))}
      {boxes.map((b) => (
        <g key={b.title}>
          <rect x={b.x} y={b.y} width={b.w} height={b.h} rx="10" className={b.accent ? "arch-box accent" : "arch-box"} />
          <text x={b.x + b.w / 2} y={b.y + 24} textAnchor="middle" className="arch-title">{b.title}</text>
          {b.sub.map((s, i) => (
            <text key={i} x={b.x + b.w / 2} y={b.y + 44 + i * 17} textAnchor="middle" className="arch-sub">{s}</text>
          ))}
        </g>
      ))}
      <text x={20} y={H - 30} className="arch-sub">Everything runs locally: Spark in local mode, Iceberg tables on the filesystem, no cloud account needed.</text>
      <text x={20} y={H - 10} className="arch-sub">`make bench` runs the same steps without Airflow; `docker compose up` runs them through the DAG.</text>
    </svg>
  );
}
