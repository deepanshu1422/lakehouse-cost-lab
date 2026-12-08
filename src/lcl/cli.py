"""`lcl` command line: generate | ingest | compact | bench | report | all."""
from __future__ import annotations

import argparse

from . import config


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="lcl", description="Lakehouse Cost Lab")
    sub = p.add_subparsers(dest="cmd", required=True)
    g = sub.add_parser("generate")
    g.add_argument("--rows", type=int, default=25_000_000)
    g.add_argument("--days", type=int, default=30)
    g.add_argument("--seed", type=int, default=7)
    g.add_argument("--chunk-rows", type=int, default=1_000_000)
    g.add_argument("--force", action="store_true")
    for name in ("ingest", "compact"):
        s = sub.add_parser(name)
        s.add_argument("layouts", nargs="*")
        s.add_argument("--force", action="store_true")
    b = sub.add_parser("bench")
    b.add_argument("layouts", nargs="*")
    b.add_argument("--repeats", type=int, default=5)
    b.add_argument("--engines", default="spark,duckdb")
    sub.add_parser("report")
    a_ = sub.add_parser("all", help="generate -> ingest -> compact -> bench -> report")
    a_.add_argument("--rows", type=int, default=25_000_000)
    a_.add_argument("--repeats", type=int, default=5)
    a = p.parse_args(argv)

    all_layouts = [lay.name for lay in config.LAYOUTS]
    if a.cmd in ("generate", "all"):
        from .generate import GenSpec, generate
        kw = dict(days=a.days, seed=a.seed, chunk_rows=a.chunk_rows) if a.cmd == "generate" else {}
        generate(GenSpec(rows=a.rows, **kw), force=getattr(a, "force", False))
    if a.cmd in ("ingest", "compact", "all"):
        from .ingest import compact, ingest
        from .spark import get_spark
        spark = get_spark(a.cmd)
        try:
            for name in getattr(a, "layouts", None) or all_layouts:
                if a.cmd in ("ingest", "all"):
                    ingest(name, force=getattr(a, "force", False), spark=spark)
                if a.cmd in ("compact", "all"):
                    compact(name, force=getattr(a, "force", False), spark=spark)
        finally:
            spark.stop()
    if a.cmd in ("bench", "all"):
        from .benchmark import run
        run(getattr(a, "layouts", None) or None, a.repeats,
            tuple(getattr(a, "engines", "spark,duckdb").split(",")))
    if a.cmd in ("report", "all"):
        from .report import main as report_main
        report_main()


if __name__ == "__main__":
    main()
