"""Airflow 2.x DAG: generate -> ingest (per layout) -> compact -> benchmark -> report.

* Every task is idempotent (see lcl.ingest markers), so retries and re-runs are
  safe: a task whose output already exists for the same inputs logs "skipping".
* Spark tasks share a 1-slot pool so only one local-mode JVM runs at a time on
  the Airflow worker (they each use all cores).
* Each task has retries, an execution timeout and an SLA; SLA misses and
  failures are logged by callbacks (swap in Slack/PagerDuty in production).
* `schedule="@once"` + unpaused on creation: `docker compose up` runs it once
  end to end. Trigger again from the UI with different params.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

from lcl import config

log = logging.getLogger("lakehouse_cost_lab")
LCL = "python -m lcl.cli"
SPARK_POOL = os.environ.get("LCL_SPARK_POOL", "spark")


def _on_failure(context) -> None:
    ti = context["task_instance"]
    log.error("task failed: dag=%s task=%s try=%s log=%s", ti.dag_id, ti.task_id, ti.try_number, ti.log_url)


def _on_sla_miss(dag, task_list, blocking_task_list, slas, blocking_tis) -> None:
    log.warning("SLA missed in %s: %s (blocked by %s)", dag.dag_id, task_list, blocking_task_list)


def _generate(rows: int, days: int, seed: int, **_) -> dict:
    from lcl.generate import GenSpec, generate
    m = generate(GenSpec(rows=int(rows), days=int(days), seed=int(seed)))
    log.info("raw zone: %s files, %.2f GB", m["files"], m["raw_bytes"] / 1e9)
    return {"files": m["files"], "raw_bytes": m["raw_bytes"]}  # small XCom only


def _report(**_) -> dict:
    from lcl.report import main
    main()
    import json
    return json.loads((config.RESULTS_DIR / "results.json").read_text())["headline"]


default_args = {
    "owner": "data-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(hours=2),
    "sla": timedelta(hours=1),
    "on_failure_callback": _on_failure,
}

with DAG(
    dag_id="lakehouse_cost_lab",
    description="Benchmark Iceberg table layouts for storage cost and query latency",
    start_date=datetime(2026, 12, 1),
    schedule="@once",
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    default_args=default_args,
    sla_miss_callback=_on_sla_miss,
    params={
        "rows": Param(int(os.environ.get("LCL_ROWS", 2_000_000)), type="integer", minimum=1000),
        "days": Param(30, type="integer", minimum=1),
        "seed": Param(7, type="integer"),
        "repeats": Param(int(os.environ.get("LCL_REPEATS", 3)), type="integer", minimum=1),
        "force": Param(False, type="boolean", description="rebuild tables even if up to date"),
    },
    tags=["lakehouse", "iceberg", "cost"],
    doc_md=__doc__,
) as dag:
    generate = PythonOperator(
        task_id="generate_raw",
        python_callable=_generate,
        op_kwargs={"rows": "{{ params.rows }}", "days": "{{ params.days }}", "seed": "{{ params.seed }}"},
    )

    force = "{{ '--force' if params.force else '' }}"
    ingested = []
    for lay in config.LAYOUTS:
        ingest = BashOperator(
            task_id=f"ingest_{lay.name}",
            bash_command=f"{LCL} ingest {lay.name} {force}",
            pool=SPARK_POOL,
            doc_md=lay.description,
        )
        generate >> ingest
        if lay.rewrite_strategy:
            maint = BashOperator(
                task_id=f"compact_{lay.name}",
                bash_command=f"{LCL} compact {lay.name} {force}",
                pool=SPARK_POOL,
                doc_md=f"rewrite_data_files ({lay.rewrite_strategy}: {lay.rewrite_sort_order}) + expire_snapshots",
            )
            ingest >> maint
            ingested.append(maint)
        else:
            ingested.append(ingest)

    benchmark = BashOperator(
        task_id="benchmark",
        bash_command=f"{LCL} bench --repeats {{{{ params.repeats }}}}",
        pool=SPARK_POOL,
        execution_timeout=timedelta(hours=4),
        sla=timedelta(hours=3),
    )
    report = PythonOperator(task_id="report", python_callable=_report)

    ingested >> benchmark >> report
