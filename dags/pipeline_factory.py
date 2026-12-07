"""Config-driven DAG factory.

Every `.json` file in ``pipeline_specs/`` becomes one Airflow DAG. A new
pipeline is therefore configuration, not code: you declare an ordered list of
typed steps and the factory wires the operators and dependencies for you.

Supported step types: ``http_request``, ``fivetran_sync``, ``hightouch_sync``,
``dbt`` (Kubernetes pod or bash), ``cloud_run_job``, ``trigger_airflow_dag``,
and ``trigger_dag_run_if_morning``.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pendulum
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

from lib.pipeline_tasks import TemplatedCloudRunJobOperator

SPECS_DIR = Path(__file__).resolve().parent / "pipeline_specs"
DEFAULT_START_DATE = datetime(2025, 1, 1)


def _load_specs() -> list[dict[str, Any]]:
    specs: list[dict[str, Any]] = []
    if not SPECS_DIR.exists():
        return specs

    for path in sorted(SPECS_DIR.glob("*.json")):
        with path.open("r", encoding="utf-8") as file:
            spec = json.load(file)
            spec["_file_path"] = str(path)
            specs.append(spec)
    return specs


def _default_args(raw_default_args: dict[str, Any] | None) -> dict[str, Any]:
    from lib.pipeline_tasks import slack_failure_callback

    raw = raw_default_args or {}
    retry_delay_minutes = int(raw.get("retry_delay_minutes", 5))
    return {
        "owner": raw.get("owner", "data-platform"),
        "depends_on_past": raw.get("depends_on_past", False),
        "retries": int(raw.get("retries", 0)),
        "retry_delay": timedelta(minutes=retry_delay_minutes),
        "on_failure_callback": slack_failure_callback,
    }


def _parse_start_date(raw: str | None) -> datetime:
    if not raw:
        return DEFAULT_START_DATE
    return datetime.fromisoformat(raw)


def _build_task(dag: DAG, step: dict[str, Any]):
    step_type = step["type"]
    task_id = step["task_id"]

    if step_type == "http_request":
        from lib.pipeline_tasks import invoke_http_request

        return PythonOperator(
            task_id=task_id,
            python_callable=invoke_http_request,
            op_kwargs={
                "url": step["url"],
                "method": step.get("method", "POST"),
                "params": step.get("params"),
                "body": step.get("body"),
                "timeout_seconds": int(step.get("timeout_seconds", 3600)),
            },
            dag=dag,
        )

    if step_type == "fivetran_sync":
        from lib.pipeline_tasks import trigger_fivetran_sync

        return PythonOperator(
            task_id=task_id,
            python_callable=trigger_fivetran_sync,
            op_kwargs={
                "connector_id": step["connector_id"],
                "connection_id": step.get("connection_id", "fivetran_default"),
                "poll_interval_seconds": int(step.get("poll_interval_seconds", 30)),
                "timeout_seconds": int(step.get("timeout_seconds", 7200)),
                "resync_scope": step.get("resync_scope"),
            },
            dag=dag,
        )

    if step_type == "hightouch_sync":
        from lib.pipeline_tasks import trigger_hightouch_sync

        return PythonOperator(
            task_id=task_id,
            python_callable=trigger_hightouch_sync,
            op_kwargs={
                "sync_id": int(step["sync_id"]),
                "connection_id": step.get("connection_id", "hightouch_default"),
                "wait_for_completion": bool(step.get("wait_for_completion", True)),
                "poll_interval_seconds": int(step.get("poll_interval_seconds", 30)),
                "timeout_seconds": int(step.get("timeout_seconds", 7200)),
                "error_on_warning": bool(step.get("error_on_warning", False)),
            },
            dag=dag,
        )

    if step_type == "dbt":
        if step.get("dbt_commands"):
            from lib.dbt_pod_task import build_dbt_kpo

            return build_dbt_kpo(dag, step)

        bash_command = step.get("bash_command")
        bash_commands = step.get("bash_commands")
        if bash_commands is not None:
            if not isinstance(bash_commands, list) or not bash_commands:
                raise ValueError(
                    f"Task '{task_id}' has invalid 'bash_commands'; expected non-empty list."
                )
            bash_command = "set -euo pipefail\n" + "\n".join(str(cmd) for cmd in bash_commands)
        if not bash_command:
            raise ValueError(
                f"Task '{task_id}' requires 'dbt_commands', 'bash_command', or 'bash_commands'."
            )

        return BashOperator(
            task_id=task_id,
            bash_command=bash_command,
            cwd=step.get("working_directory"),
            dag=dag,
        )

    if step_type == "cloud_run_job":
        container_override: dict[str, Any] = {}

        args = step.get("args")
        if args is not None:
            if not isinstance(args, list):
                raise ValueError(f"Task '{task_id}' has invalid 'args'; expected list.")
            container_override["args"] = [str(arg) for arg in args]

        env = step.get("env")
        if env is not None:
            if not isinstance(env, dict):
                raise ValueError(f"Task '{task_id}' has invalid 'env'; expected object.")
            container_override["env"] = [
                {"name": str(key), "value": str(value)} for key, value in env.items()
            ]

        overrides = {"container_overrides": [container_override]} if container_override else None

        return TemplatedCloudRunJobOperator(
            task_id=task_id,
            project_id=step["project_id"],
            region=step["region"],
            job_name=step["job_name"],
            overrides=overrides,
            polling_period_seconds=int(step.get("poll_interval_seconds", 30)),
            timeout_seconds=int(step.get("timeout_seconds", 3600)),
            dag=dag,
        )

    if step_type == "trigger_airflow_dag":
        op = TriggerDagRunOperator(
            task_id=task_id,
            trigger_dag_id=step["target_dag_id"],
            conf=step.get("conf"),
            wait_for_completion=bool(step.get("wait_for_completion", True)),
            reset_dag_run=bool(step.get("reset_dag_run", False)),
            poke_interval=int(step.get("poke_interval_seconds", 30)),
            dag=dag,
        )
        if step.get("trigger_rule"):
            op.trigger_rule = step["trigger_rule"]
        return op

    if step_type == "trigger_dag_run_if_morning":
        from lib.pipeline_tasks import trigger_dag_run_if_morning_callable

        return PythonOperator(
            task_id=task_id,
            python_callable=trigger_dag_run_if_morning_callable,
            op_kwargs={
                "target_dag_id": step["target_dag_id"],
                "timezone": step.get("timezone", "Europe/Berlin"),
                "run_only_when_hour": step.get("run_only_when_hour", [8]),
                "conf": step.get("conf"),
            },
            dag=dag,
        )

    raise ValueError(f"Unsupported step type '{step_type}' for task '{task_id}'.")


def _wire_dependencies(tasks_by_id: dict[str, Any], steps: list[dict[str, Any]]) -> None:
    """Wire task dependencies from the JSON spec.

    Dependency rules (per step):
      "depends_on": ["a", "b"]  ->  waits for tasks a and b  (fan-in)
      "depends_on": []          ->  no upstream, starts immediately (parallel)
      key absent                ->  chains to the previous task  (sequential)
    """
    all_task_ids = set(tasks_by_id.keys())
    previous_task = None

    for step in steps:
        task_id = step["task_id"]
        current_task = tasks_by_id[task_id]
        explicit_dependencies = step.get("depends_on")

        if explicit_dependencies is not None:
            for upstream_id in explicit_dependencies:
                if upstream_id not in all_task_ids:
                    raise ValueError(
                        f"Task '{task_id}' depends_on '{upstream_id}' "
                        f"which does not exist. Available: {sorted(all_task_ids)}"
                    )
                tasks_by_id[upstream_id] >> current_task
        elif previous_task is not None:
            previous_task >> current_task

        previous_task = current_task


def _build_dag(spec: dict[str, Any]) -> DAG:
    start_date = _parse_start_date(spec.get("start_date"))
    tz = spec.get("timezone")
    tz_info = pendulum.timezone(tz) if tz else None
    if tz_info and start_date.tzinfo is None:
        start_date = start_date.replace(tzinfo=tz_info)

    schedule_raw = spec.get("schedule")
    schedule: Any = schedule_raw
    if isinstance(schedule_raw, str) and schedule_raw.strip():
        from airflow.timetables.interval import CronDataIntervalTimetable

        schedule = CronDataIntervalTimetable(
            schedule_raw, timezone=tz_info or pendulum.timezone("UTC")
        )

    dag_kwargs: dict[str, Any] = {
        "dag_id": spec["dag_id"],
        "schedule": schedule,
        "start_date": start_date,
        "catchup": bool(spec.get("catchup", False)),
        "tags": spec.get("tags", ["config-driven"]),
        "default_args": _default_args(spec.get("default_args")),
        "max_active_runs": int(spec.get("max_active_runs", 1)),
        "description": spec.get("description", "Config-driven pipeline DAG"),
    }

    dag = DAG(**dag_kwargs)

    tasks_by_id: dict[str, Any] = {}
    for step in spec.get("steps", []):
        task = _build_task(dag=dag, step=step)
        tasks_by_id[step["task_id"]] = task

    _wire_dependencies(tasks_by_id=tasks_by_id, steps=spec.get("steps", []))
    return dag


for pipeline_spec in _load_specs():
    dag_object = _build_dag(pipeline_spec)
    globals()[dag_object.dag_id] = dag_object
