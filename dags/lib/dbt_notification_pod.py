"""Slack notification script for dbt KubernetesPodOperator tasks.

This module runs INSIDE the dbt pod (not in the Airflow scheduler).
``dags/lib/dbt_pod_task.py`` loads this file's contents as text at DAG-parse
time and embeds them into the bash command sent to the pod via::

    python3 -c '<contents>' '<dbt_cmd>'

Constraints:

- Use only the Python standard library plus ``google-cloud-secret-manager``
  (the dependencies present in the dbt Docker image).
- Must NOT import anything from this repo; the pod has no access to ``dags/``.

The script:

1. Runs the wrapped dbt command via ``/bin/bash -c``.
2. Parses ``target/run_results.json`` (or ``target/sources.json`` for
   ``dbt source freshness``).
3. Looks up file paths from ``target/manifest.json``.
4. Posts a Slack message with a monospaced table of failures + warnings.
5. Exits with the original dbt exit code (mapping ``2`` -> ``0`` so a warn-only
   build does not fail the Airflow task).

Can also be run directly for local debugging from a folder that contains a dbt
``target/`` subdirectory::

    python3 dags/lib/dbt_notification_pod.py "echo simulated dbt run"
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path

# Redundant suffix dbt adds to test failure messages — the Status column already conveys it.
_CONFIGURED_RE = re.compile(r",?\s*configured to (?:fail|warn)[^\n]*$", re.IGNORECASE)

# Test-name prefix → friendly label. Ordered so longer / more specific prefixes win first.
_TEST_CLASSIFIERS = [
    ("dbt_utils_unique_combination_of_columns_", "unique combo"),
    ("unique_combination_of_columns_", "unique combo"),
    ("dbt_utils_expression_is_true_", "expression"),
    ("dbt_utils_at_least_one_", "at least one"),
    ("dbt_utils_", "dbt_utils"),
    ("not_null_", "not null"),
    ("accepted_values_", "accepted values"),
    ("relationships_", "relationships"),
    ("unique_", "unique"),
    ("assertion__", "assertion"),
    ("assertion_", "assertion"),
    ("warning__", "warning"),
    ("warning_", "warning"),
    ("test_", "singular"),
]

# Rendering caps. Per-column width auto-shrinks to the longest cell, up to these caps.
MAX_ROWS = 20
NAME_WIDTH = 60
DETAIL_WIDTH = 90
PATH_WIDTH = 100


def _clean_detail(detail):
    return _CONFIGURED_RE.sub("", detail or "").strip()


def _classify_row(uid, name, is_freshness_check):
    """Return ``(entity, type_label, display_name)`` for a single row."""
    resource = uid.split(".", 1)[0] if uid else ""

    if is_freshness_check or resource == "source":
        return "source", "freshness", name
    if resource == "test":
        lower = (name or "").lower()
        for prefix, label in _TEST_CLASSIFIERS:
            if lower.startswith(prefix):
                return "test", label, name[len(prefix) :]
        return "test", "", name
    if resource:
        # model, snapshot, seed, analysis, operation, unit_test, semantic_model, …
        return resource, "", name
    return "unknown", "", name


def _status_label(status):
    if status in ("error", "fail", "runtime error"):
        return "ERROR"
    if status == "warn":
        return "WARN"
    return (status or "").upper()


def _parse_freshness(path):
    data = json.loads(path.read_text())
    items = []
    for src in data.get("results", []):
        status = src.get("status", "pass")
        uid = src.get("unique_id", "")
        name = uid.replace("source.", "").replace(".", " / ", 1) if uid else "unknown"
        max_loaded = src.get("max_loaded_at")
        criteria = src.get("criteria", {})
        threshold = ""
        if status == "error":
            ea = criteria.get("error_after", {})
            threshold = f"{ea.get('count', '?')}{ea.get('period', 'd')[0]}"
        elif status == "warn":
            wa = criteria.get("warn_after", {})
            threshold = f"{wa.get('count', '?')}{wa.get('period', 'd')[0]}"
        age = ""
        if max_loaded:
            try:
                loaded_dt = datetime.fromisoformat(max_loaded.replace("Z", "+00:00"))
                delta = datetime.now(UTC) - loaded_dt
                hours = delta.total_seconds() / 3600
                age = f"{hours / 24:.0f}d" if hours >= 24 else f"{hours:.0f}h"
            except Exception:
                age = "?"
        detail = f"loaded {age} ago (threshold {threshold})" if age else ""
        items.append({"name": name, "status": status, "detail": detail, "uid": uid})
    return items


def _parse_run_results(path):
    data = json.loads(path.read_text())
    items = []
    for r in data.get("results", []):
        status = r.get("status", "pass")
        uid = r.get("unique_id") or ""
        parts = uid.split(".")
        # dbt unique_id layouts:
        #   test.<package>.<test_name>.<hash>   (generic schema tests)
        #   test.<package>.<test_name>          (singular tests, no hash)
        #   model.<package>.<model_name>        (and snapshot/seed/analysis)
        if len(parts) >= 3 and parts[0] == "test":
            name = parts[2]
        elif len(parts) >= 2:
            name = ".".join(parts[-2:])
        else:
            name = uid
        msg = r.get("message") or ""
        if len(msg) > 200:
            msg = msg[:200] + "..."
        items.append({"name": name, "status": status, "detail": msg, "uid": uid})
    return items


def _read_json(path):
    try:
        return json.loads(path.read_text())
    except Exception:
        return {}


def _paths_from_manifest(data):
    """Return ``{unique_id: original_file_path}`` for nodes + sources."""
    out = {}
    for section in ("nodes", "sources"):
        for uid, node in (data.get(section) or {}).items():
            ofp = node.get("original_file_path") or ""
            if ofp:
                out[uid] = ofp
    return out


def _get_webhook(secret_project, secret_name):
    try:
        from google.cloud import secretmanager

        client = secretmanager.SecretManagerServiceClient()
        name = f"projects/{secret_project}/secrets/{secret_name}/versions/latest"
        return client.access_secret_version(request={"name": name}).payload.data.decode()
    except Exception as e:
        print(f"[dbt-notify] Could not fetch Slack webhook: {e}", file=sys.stderr)
        return None


def _truncate(value, width):
    if len(value) <= width:
        return value
    return value[: width - 1] + "…"


def _detect_subcommand(dbt_cmd):
    for token in dbt_cmd.split():
        if token in ("run", "build", "test", "seed", "snapshot", "source"):
            return "dbt source freshness" if token == "source" else f"dbt {token}"
    return "dbt"


def _to_row(item, is_freshness_check):
    entity, type_label, display_name = _classify_row(
        item.get("uid", ""), item.get("name", ""), is_freshness_check
    )
    raw_path = item.get("path", "")
    # Show only the parent folder; the basename is already conveyed by the Name column.
    folder = raw_path.rsplit("/", 1)[0] if "/" in raw_path else ""
    return {
        "status": _status_label(item.get("status", "")),
        "entity": entity,
        "type": type_label,
        "name": display_name,
        "detail": _clean_detail(item.get("detail", "")),
        "path": folder,
    }


def _build_table_lines(rows):
    """Render rows as a list of aligned monospaced table lines (no code fences)."""
    status_width = max(len("Status"), max((len(r["status"]) for r in rows), default=0))
    entity_width = max(len("Entity"), max((len(r["entity"]) for r in rows), default=0))
    type_width = max(len("Type"), max((len(r["type"]) for r in rows), default=0))
    name_width = min(NAME_WIDTH, max(len("Name"), max((len(r["name"]) for r in rows), default=0)))
    detail_width = min(
        DETAIL_WIDTH, max(len("Detail"), max((len(r["detail"]) for r in rows), default=0))
    )
    path_width = min(PATH_WIDTH, max(len("Path"), max((len(r["path"]) for r in rows), default=0)))

    lines = [
        f"{'Status':<{status_width}}  {'Entity':<{entity_width}}  {'Type':<{type_width}}  "
        f"{'Name':<{name_width}}  {'Detail':<{detail_width}}  Path",
        f"{'─' * status_width}  {'─' * entity_width}  {'─' * type_width}  "
        f"{'─' * name_width}  {'─' * detail_width}  {'─' * path_width}",
    ]
    for r in rows:
        lines.append(
            f"{r['status']:<{status_width}}  "
            f"{r['entity']:<{entity_width}}  "
            f"{r['type']:<{type_width}}  "
            f"{_truncate(r['name'], name_width):<{name_width}}  "
            f"{_truncate(r['detail'], detail_width):<{detail_width}}  "
            f"{_truncate(r['path'], path_width)}"
        )
    return lines


def _build_blocks(header, dag_id, task_id, table_text, passed_count, log_url):
    blocks = [
        {"type": "header", "text": {"type": "plain_text", "text": header}},
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*DAG:*\n`{dag_id}`"},
                {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
            ],
        },
        {"type": "section", "text": {"type": "mrkdwn", "text": table_text}},
        {
            "type": "context",
            "elements": [{"type": "mrkdwn", "text": f"{passed_count} passed."}],
        },
    ]
    if log_url:
        blocks.append(
            {
                "type": "actions",
                "elements": [
                    {
                        "type": "button",
                        "text": {"type": "plain_text", "text": "View Task Log"},
                        "url": log_url,
                        "style": "danger",
                    }
                ],
            }
        )
    return blocks


def _post_to_slack(webhook_url, blocks):
    payload = json.dumps({"blocks": blocks}).encode()
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        urllib.request.urlopen(req, timeout=30)
    except Exception as e:
        print(f"[dbt-notify] Slack post failed: {e}", file=sys.stderr)


def main():
    dbt_cmd = sys.argv[1]
    dag_id = os.environ.get("DBT_NOTIFY_DAG_ID", "")
    task_id = os.environ.get("DBT_NOTIFY_TASK_ID", "")
    run_id = os.environ.get("DBT_NOTIFY_RUN_ID", "")
    base_url = os.environ.get("DBT_NOTIFY_AIRFLOW_BASE_URL", "")
    secret_project = os.environ.get("DBT_NOTIFY_SECRET_PROJECT", "")
    secret_name = os.environ.get("DBT_NOTIFY_SECRET_NAME", "")
    notify_on_warn = os.environ.get("DBT_NOTIFY_ON_WARN", "false").lower() == "true"

    log_url = ""
    if base_url and dag_id and run_id and task_id:
        log_url = (
            f"{base_url}/dags/{dag_id}"
            f"/runs/{urllib.parse.quote(run_id, safe='')}"
            f"/tasks/{urllib.parse.quote(task_id, safe='')}"
        )

    proc = subprocess.run(["/bin/bash", "-c", dbt_cmd])
    dbt_exit = proc.returncode

    is_freshness = "source freshness" in dbt_cmd or "source freshness" in dbt_cmd.replace("  ", " ")

    items = []
    sources_path = Path("target/sources.json")
    results_path = Path("target/run_results.json")
    manifest_path = Path("target/manifest.json")
    if is_freshness and sources_path.exists():
        items = _parse_freshness(sources_path)
    elif results_path.exists():
        items = _parse_run_results(results_path)

    manifest = _read_json(manifest_path) if manifest_path.exists() else {}
    manifest_paths = _paths_from_manifest(manifest)
    for item in items:
        item["path"] = manifest_paths.get(item["uid"], "")

    warns = [i for i in items if i["status"] == "warn"]
    errors = [i for i in items if i["status"] in ("error", "fail", "runtime error")]
    passed = [i for i in items if i["status"] not in ("warn", "error", "fail", "runtime error")]

    warn_only = warns and not errors
    if not warns and not errors:
        return dbt_exit
    if warn_only and not notify_on_warn:
        return 0

    webhook_url = _get_webhook(secret_project, secret_name)
    if not webhook_url:
        return 0 if dbt_exit == 2 else dbt_exit

    subcommand = _detect_subcommand(dbt_cmd)
    header = f"{subcommand} — {len(errors)} error(s), {len(warns)} warning(s)"

    rows = [_to_row(i, is_freshness) for i in errors] + [_to_row(i, is_freshness) for i in warns]
    truncated_count = max(0, len(rows) - MAX_ROWS)
    rows = rows[:MAX_ROWS]

    table_lines = _build_table_lines(rows)
    if truncated_count:
        table_lines.append(f"…and {truncated_count} more (see task log)")
    table_text = "```\n" + "\n".join(table_lines) + "\n```"

    blocks = _build_blocks(header, dag_id, task_id, table_text, len(passed), log_url)
    _post_to_slack(webhook_url, blocks)

    return 0 if dbt_exit == 2 else dbt_exit


if __name__ == "__main__":
    sys.exit(main())
