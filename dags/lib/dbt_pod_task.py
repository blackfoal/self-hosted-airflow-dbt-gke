"""Build the dbt KubernetesPodOperator task with a Slack-notifying wrapper.

Encapsulates how a ``type: "dbt"`` step from a pipeline spec is turned into a
KubernetesPodOperator running on the cluster:

- Loads the pod-side notification script (``dbt_notification_pod.py``) and
  inlines its text into the bash command via ``python3 -c``.
- Normalizes dbt run/build commands to include ``--cache-selected-only``.
- Configures the KPO with image, namespace, service account, env vars, and a
  failure callback.

``pipeline_factory.py`` calls :func:`build_dbt_kpo` and gets back a
ready-to-use KubernetesPodOperator.

Environment configuration (set in Helm values / cluster env):
  DBT_PROJECT_IMAGE       default dbt runner image, e.g.
                          ``<REGION>-docker.pkg.dev/<DATA_PROJECT>/airflow-images/dbt-project:latest``
  DBT_NOTIFY_SECRET_PROJECT  GCP project that holds the Slack webhook secret
"""

from __future__ import annotations

import os
import shlex
from pathlib import Path
from typing import Any

from airflow import DAG

from lib.pipeline_tasks import AIRFLOW_UI_BASE_URL, dbt_kpo_failure_callback

# The dbt runner image is built and pushed by the dbt repo's CD pipeline.
# Override per-step with "image", or globally with DBT_PROJECT_IMAGE.
DBT_DEFAULT_IMAGE = os.environ.get(
    "DBT_PROJECT_IMAGE",
    "<REGION>-docker.pkg.dev/<DATA_PROJECT>/airflow-images/dbt-project:latest",
)
DBT_DEFAULT_IMAGE_PULL_POLICY = "Always"

_SECRET_MANAGER_PROJECT = os.environ.get("DBT_NOTIFY_SECRET_PROJECT", "<DATA_PROJECT>")
_SLACK_WEBHOOK_SECRET = "airflow-variables-slack_webhook_url"

# Pod script content, loaded once at DAG-parse time and embedded as text
# in the bash command sent to each dbt pod.
_POD_SCRIPT = (Path(__file__).resolve().parent / "dbt_notification_pod.py").read_text(
    encoding="utf-8"
)


def _inject_cache_selected_only(command: str) -> str:
    """Add ``--cache-selected-only`` to dbt run/build commands when missing."""
    if not command.strip():
        return command

    try:
        tokens = shlex.split(command)
    except ValueError:
        # Keep original command if tokenization fails.
        return command

    if "--cache-selected-only" in tokens:
        return command

    first_non_flag_index = next(
        (index for index, token in enumerate(tokens) if not token.startswith("-")),
        None,
    )
    if first_non_flag_index is None:
        return command

    subcommand = tokens[first_non_flag_index]
    if subcommand not in {"run", "build"}:
        return command

    tokens.insert(first_non_flag_index + 1, "--cache-selected-only")
    return shlex.join(tokens)


def _wrap_with_notification(shell_script: str) -> str:
    """Wrap a dbt shell command with the pod-side notification script.

    The pod runs ``python3 -c '<pod script>' '<dbt command>'``; the pod script
    invokes the dbt command via ``/bin/bash -c`` and then posts a Slack message
    when warnings or errors are detected.
    """
    escaped = shell_script.replace("'", "'\\''")
    return f"python3 -c {shlex.quote(_POD_SCRIPT)} '{escaped}'"


def build_dbt_kpo(dag: DAG, step: dict[str, Any]):
    """Build a KubernetesPodOperator for a ``type: "dbt"`` pipeline step.

    Required spec keys: ``task_id`` (str), ``dbt_commands`` (list[str], each a
    dbt CLI invocation *without* the leading ``dbt``, e.g.
    ``["build --select tag:daily"]``).

    Optional: ``image``, ``image_pull_policy``, ``dbt_cache_selected_only``
    (default True), ``notify_on_warn`` (default False), ``retries`` (default 0).

    The pod sets ``DBT_DEP_ENV=prod`` so it matches the partial-parse cache
    baked by dbt CD; otherwise dbt reparses the whole project. The pod exit code
    matches dbt's, except ``2`` (warn-only) is mapped to ``0`` so a warn-only
    build does not fail the Airflow task.
    """
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

    task_id = step["task_id"]
    dbt_commands = step.get("dbt_commands")
    if not dbt_commands or not isinstance(dbt_commands, list):
        raise ValueError(f"Task '{task_id}' has invalid 'dbt_commands'; expected non-empty list.")

    cache_selected_only = bool(step.get("dbt_cache_selected_only", True))
    normalized_commands: list[str] = []
    for raw_command in dbt_commands:
        command = str(raw_command).strip()
        if cache_selected_only:
            command = _inject_cache_selected_only(command)
        normalized_commands.append(f"dbt {command}")

    shell_script = " && ".join(normalized_commands)
    wrapped_script = _wrap_with_notification(shell_script)
    notify_on_warn = str(bool(step.get("notify_on_warn", False))).lower()

    return KubernetesPodOperator(
        task_id=task_id,
        name=task_id.replace("_", "-")[:63],
        image=step.get("image", DBT_DEFAULT_IMAGE),
        image_pull_policy=step.get("image_pull_policy", DBT_DEFAULT_IMAGE_PULL_POLICY),
        cmds=["/bin/bash", "-c"],
        arguments=[wrapped_script],
        namespace="airflow",
        service_account_name="airflow-scheduler",
        is_delete_operator_pod=True,
        get_logs=True,
        startup_timeout_seconds=300,
        env_vars={
            # CD compiles the image cache with this set. The pod must match it
            # or dbt rejects partial_parse.msgpack and reparses the project.
            "DBT_DEP_ENV": "prod",
            "DBT_NOTIFY_DAG_ID": dag.dag_id,
            "DBT_NOTIFY_TASK_ID": task_id,
            "DBT_NOTIFY_RUN_ID": "{{ run_id }}",
            "DBT_NOTIFY_AIRFLOW_BASE_URL": AIRFLOW_UI_BASE_URL,
            "DBT_NOTIFY_SECRET_PROJECT": _SECRET_MANAGER_PROJECT,
            "DBT_NOTIFY_SECRET_NAME": _SLACK_WEBHOOK_SECRET,
            "DBT_NOTIFY_ON_WARN": notify_on_warn,
        },
        on_failure_callback=dbt_kpo_failure_callback,
        retries=int(step.get("retries", 0)),
        dag=dag,
    )
