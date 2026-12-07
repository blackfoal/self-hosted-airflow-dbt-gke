#!/usr/bin/env python3
"""Validate pipeline spec JSON files against expected structure."""

from __future__ import annotations

import json
import sys
from pathlib import Path

SPECS_DIR = Path(__file__).resolve().parents[2] / "dags" / "pipeline_specs"

VALID_STEP_TYPES = {
    "fivetran_sync",
    "dbt",
    "hightouch_sync",
    "http_request",
    "cloud_run_job",
    "trigger_airflow_dag",
    "trigger_dag_run_if_morning",
}

REQUIRED_STEP_FIELDS: dict[str, set[str]] = {
    "fivetran_sync": {"task_id", "type", "connector_id"},
    "dbt": {"task_id", "type"},
    "hightouch_sync": {"task_id", "type", "sync_id"},
    "http_request": {"task_id", "type", "url"},
    "cloud_run_job": {"task_id", "type", "project_id", "region", "job_name"},
    "trigger_airflow_dag": {"task_id", "type", "target_dag_id"},
    "trigger_dag_run_if_morning": {"task_id", "type", "target_dag_id"},
}


def validate_spec(path: Path) -> list[str]:
    errors: list[str] = []
    try:
        with path.open("r", encoding="utf-8") as f:
            spec = json.load(f)
    except json.JSONDecodeError as e:
        return [f"{path.name}: Invalid JSON — {e}"]

    if not isinstance(spec, dict):
        return [f"{path.name}: Top-level value must be an object"]

    if "dag_id" not in spec:
        errors.append(f"{path.name}: Missing required field 'dag_id'")
    if "steps" not in spec:
        errors.append(f"{path.name}: Missing required field 'steps'")
        return errors

    steps = spec["steps"]
    if not isinstance(steps, list) or not steps:
        errors.append(f"{path.name}: 'steps' must be a non-empty list")
        return errors

    task_ids: set[str] = set()
    for i, step in enumerate(steps):
        prefix = f"{path.name}: steps[{i}]"
        if not isinstance(step, dict):
            errors.append(f"{prefix}: Must be an object")
            continue

        step_type = step.get("type")
        task_id = step.get("task_id")

        if not task_id:
            errors.append(f"{prefix}: Missing 'task_id'")
        elif task_id in task_ids:
            errors.append(f"{prefix}: Duplicate task_id '{task_id}'")
        else:
            task_ids.add(task_id)

        if not step_type:
            errors.append(f"{prefix}: Missing 'type'")
        elif step_type not in VALID_STEP_TYPES:
            errors.append(
                f"{prefix}: Invalid type '{step_type}'. "
                f"Valid: {', '.join(sorted(VALID_STEP_TYPES))}"
            )
        else:
            required = REQUIRED_STEP_FIELDS.get(step_type, set())
            missing = required - step.keys()
            if missing:
                errors.append(
                    f"{prefix}: Missing required fields for '{step_type}': "
                    f"{', '.join(sorted(missing))}"
                )

        if step_type == "dbt":
            has_dbt_cmds = "dbt_commands" in step
            has_bash = "bash_command" in step or "bash_commands" in step
            if not has_dbt_cmds and not has_bash:
                errors.append(
                    f"{prefix}: dbt step requires 'dbt_commands', "
                    "'bash_command', or 'bash_commands'"
                )

            if "notify_on_warn" in step and not isinstance(step["notify_on_warn"], bool):
                errors.append(f"{prefix}: 'notify_on_warn' must be a boolean")

        if "retries" in step:
            if not isinstance(step["retries"], int) or step["retries"] < 0:
                errors.append(f"{prefix}: 'retries' must be a non-negative integer")

        if step_type == "fivetran_sync" and "resync_scope" in step:
            scope = step["resync_scope"]
            if not isinstance(scope, dict) or not scope:
                errors.append(
                    f"{prefix}: 'resync_scope' must be a non-empty object "
                    "mapping schema name to a list of table names"
                )
            else:
                for schema_name, tables in scope.items():
                    if not isinstance(tables, list) or not tables:
                        errors.append(
                            f"{prefix}: 'resync_scope[{schema_name}]' must be a non-empty list"
                        )

        if step_type == "cloud_run_job":
            args = step.get("args")
            if args is not None and not isinstance(args, list):
                errors.append(f"{prefix}: 'args' must be a list when provided")

            env = step.get("env")
            if env is not None:
                if not isinstance(env, dict):
                    errors.append(f"{prefix}: 'env' must be an object when provided")
                else:
                    non_string_keys = [key for key in env if not isinstance(key, str)]
                    if non_string_keys:
                        errors.append(f"{prefix}: 'env' keys must be strings")

        deps = step.get("depends_on")
        if deps is not None:
            if not isinstance(deps, list):
                errors.append(f"{prefix}: 'depends_on' must be a list")
            else:
                for dep in deps:
                    if dep not in task_ids and dep != task_id:
                        errors.append(f"{prefix}: depends_on references unknown task_id '{dep}'")

    return errors


def main() -> int:
    if not SPECS_DIR.exists():
        print(f"Specs directory not found: {SPECS_DIR}")
        return 1

    spec_files = sorted(SPECS_DIR.glob("*.json"))
    if not spec_files:
        print("No pipeline spec files found.")
        return 0

    all_errors: list[str] = []
    for path in spec_files:
        all_errors.extend(validate_spec(path))

    if all_errors:
        print(f"Found {len(all_errors)} error(s):\n")
        for error in all_errors:
            print(f"  ✗ {error}")
        return 1

    print(f"Validated {len(spec_files)} pipeline spec(s) — all OK.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
