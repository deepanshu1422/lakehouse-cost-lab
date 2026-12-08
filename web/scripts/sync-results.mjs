// Copy ../results/results.json into src/data so the site builds from web/ alone
// (the copy is committed too, so a deploy that only uploads web/ still works).
import { copyFileSync, existsSync, mkdirSync } from "node:fs";
const src = new URL("../../results/results.json", import.meta.url);
const dst = new URL("../src/data/results.json", import.meta.url);
if (existsSync(src)) {
  mkdirSync(new URL("../src/data/", import.meta.url), { recursive: true });
  copyFileSync(src, dst); console.log("synced results.json"); }
else if (!existsSync(dst)) { console.error("no results.json found"); process.exit(1); }
