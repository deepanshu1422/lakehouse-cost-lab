export type Engine = "spark" | "duckdb";
export type QueryId = "q1" | "q2" | "q3" | "q4" | "q5";

export interface Stats {
  data_files: number;
  data_bytes: number;
  records: number;
  avg_file_bytes: number;
  min_file_bytes: number;
  max_file_bytes: number;
  metadata_bytes: number;
}

export interface LayoutResult {
  name: string;
  title: string;
  description: string;
  table: string;
  config: {
    codec_final: string;
    distribution: "random" | "hash";
    local_sort: string[];
    rewrite: string | null;
    rewrite_sort_order: string | null;
    target_file_mb: number;
    row_group_mb: number;
  };
  stats: Stats;
  stats_before_rewrite: Stats | null;
  write_seconds: number | null;
  rewrite_seconds: number | null;
  storage_saved_pct: number;
  compression_ratio_vs_raw_csv: number;
  extrapolation_1pb: { tb: number; s3_usd_month: number; s3_usd_month_saved: number };
  latency: Record<Engine, Record<QueryId, number>>;
  speedup: Record<Engine, Record<QueryId | "geomean", number>>;
}

export interface QueryDef {
  id: QueryId;
  name: string;
  profile: string;
  description: string;
  spark_sql: string;
  duckdb_sql: string;
}

export interface Results {
  generated_at: string;
  dataset: { rows: number; days: number; seed: number; raw_csv_bytes: number; raw_files: number };
  environment: Record<string, string | number>;
  baseline: string;
  queries: QueryDef[];
  benchmark: {
    repeats: number;
    warmup_runs: number;
    engines: Record<Engine, { source: string; results_identical_across_layouts: Record<string, boolean> }>;
    raw: Record<Engine, Record<string, Record<QueryId, { median_ms: number; samples_ms: number[] }>>>;
  };
  layouts: LayoutResult[];
  headline: {
    best_storage_layout: string;
    best_storage_saved_pct: number;
    fastest_layout_by_engine: Record<Engine, string>;
    fastest_geomean_speedup: Record<Engine, number>;
    s3_usd_month_saved_at_1pb: number;
  };
  pricing_note: string;
}
