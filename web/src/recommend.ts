// Client-side port of src/lcl/recommend.py (same formula, same tie rule),
// so the static site can run the recommender without the API.
import type { Engine, LayoutResult, Results } from "./types";

export const PROFILES = ["join", "point", "range", "scan", "topn"] as const;
export type Profile = (typeof PROFILES)[number];
export const TIE_PCT = 3;

export interface Ranked {
  layout: LayoutResult;
  score: number;
  speedup: number;
  expectedMs: number;
  buildSeconds: number;
}

export function recommend(
  res: Results,
  weights: Record<Profile, number>,
  storageWeight: number,
  engine: Engine,
  ingest: "batch" | "streaming",
): { pick: Ranked; ranking: Ranked[]; tied: Ranked[]; baseMs: number } | null {
  const total = PROFILES.reduce((s, p) => s + weights[p], 0);
  if (total <= 0) return null;
  const w = Object.fromEntries(PROFILES.map((p) => [p, weights[p] / total])) as Record<Profile, number>;
  const byProfile = Object.fromEntries(res.queries.map((q) => [q.profile, q.id]));
  const expected = (x: LayoutResult) =>
    PROFILES.reduce((s, p) => s + (w[p] ? w[p] * x.latency[engine][byProfile[p] as keyof typeof x.latency.spark] : 0), 0);

  const base = res.layouts.find((x) => x.name === res.baseline)!;
  const baseMs = expected(base);
  const baseBytes = base.stats.data_bytes;
  const candidates = ingest === "streaming" ? res.layouts.filter((x) => x.config.distribution === "random") : res.layouts;
  const ranking = candidates
    .map((x) => {
      const ms = expected(x);
      const speedup = baseMs / ms;
      const storageRatio = baseBytes / x.stats.data_bytes;
      return {
        layout: x,
        score: Math.pow(speedup, 1 - storageWeight) * Math.pow(storageRatio, storageWeight),
        speedup,
        expectedMs: ms,
        buildSeconds: (x.write_seconds ?? 0) + (x.rewrite_seconds ?? 0),
      };
    })
    .sort((a, b) => b.score - a.score);
  const top = ranking[0].score;
  const tied = ranking.filter((r) => r.score >= top * (1 - TIE_PCT / 100));
  const pick = tied.reduce((a, b) => (b.buildSeconds < a.buildSeconds ? b : a));
  return { pick, ranking, tied, baseMs };
}
