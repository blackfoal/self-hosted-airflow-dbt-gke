from __future__ import annotations

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request

from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.sdk.bases.hook import BaseHook

# Public base URL of the Airflow UI, used to build "View Task Log" deep links
# in Slack notifications. Set AIRFLOW_UI_BASE_URL in the Helm values / env.
AIRFLOW_UI_BASE_URL = os.environ.get("AIRFLOW_UI_BASE_URL", "https://airflow.example.com")


def build_task_log_url(dag_id: str, run_id: str, task_id: str) -> str:
    """Airflow 3 task-instance URL: ``/dags/{dag_id}/runs/{run_id}/tasks/{task_id}``.

    Both ``run_id`` and ``task_id`` are URL-encoded so colons, plus signs,
    and other special characters in the run_id survive the path.
    """
    return (
        f"{AIRFLOW_UI_BASE_URL}/dags/{dag_id}"
        f"/runs/{urllib.parse.quote(run_id, safe='')}"
        f"/tasks/{urllib.parse.quote(task_id, safe='')}"
    )


def _format_exception_for_slack(exception: BaseException | None) -> tuple[str, str]:
    """Return ``(summary, traceback_tail)`` safe for Slack mrkdwn code blocks.

    Leading with the short summary keeps the alert scannable; the traceback is
    trimmed from the end so the final error line is preserved. Triple backticks
    inside the exception text are neutralized so they cannot break the fence.
    """
    import traceback

    if exception is None:
        return "No exception captured", ""

    summary = f"{type(exception).__name__}: {exception}"
    # Cap summary so the header section stays readable in Slack.
    if len(summary) > 500:
        summary = summary[:497] + "..."

    tb = "".join(traceback.format_exception(type(exception), exception, exception.__traceback__))
    # Keep the tail (final frames + error); drop mid-stack noise when long.
    tb_tail = tb[-1200:] if len(tb) > 1200 else tb
    if len(tb) > 1200:
        tb_tail = "...\n" + tb_tail.lstrip()

    # Neutralize markdown that would break Slack mrkdwn fences / inline code.
    summary = summary.replace("```", "'''").replace("`", "'")
    tb_tail = tb_tail.replace("```", "'''")
    return summary, tb_tail


def slack_failure_callback(context: dict) -> None:
    """Post a Slack notification when a task fails.

    Reads the webhook URL from the Airflow variable ``slack_webhook_url``
    (backed by Secret Manager).  Silently logs errors instead of raising so
    a broken notification never masks the real failure.
    """
    import logging

    from airflow.sdk import Variable

    log = logging.getLogger(__name__)

    try:
        webhook_url = Variable.get("slack_webhook_url")
    except Exception:
        log.warning("Slack webhook URL not configured — skipping notification.")
        return

    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else context.get("dag", {}).dag_id
    task_id = ti.task_id if ti else "unknown"
    run_id = ti.run_id if ti else "unknown"
    execution_date = str(context.get("logical_date", ""))
    exception = context.get("exception")
    summary, tb_tail = _format_exception_for_slack(exception)

    error_mrkdwn = f"*Error:*\n`{summary}`"
    if tb_tail:
        error_mrkdwn += f"\n*Traceback (tail):*\n```{tb_tail}```"
    # Slack section text hard limit is 3000 chars.
    if len(error_mrkdwn) > 2900:
        error_mrkdwn = error_mrkdwn[:2897] + "..."

    log_url = build_task_log_url(dag_id, run_id, task_id)

    blocks = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": f"Task Failed: {dag_id}.{task_id}"},
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*DAG:*\n`{dag_id}`"},
                {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
                {"type": "mrkdwn", "text": f"*Execution Date:*\n{execution_date}"},
                {"type": "mrkdwn", "text": f"*Run ID:*\n`{run_id}`"},
            ],
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": error_mrkdwn,
            },
        },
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
        },
    ]

    # Fallback plain text so Slack search / notifications still surface the error.
    payload = json.dumps(
        {
            "text": f"Task Failed: {dag_id}.{task_id} — {summary}",
            "blocks": blocks,
        }
    ).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            body = resp.read().decode("utf-8", errors="replace")
            if resp.status >= 300 or body.strip().lower() not in {"ok", ""}:
                log.warning(
                    "Slack webhook unexpected response for %s.%s: status=%s body=%s",
                    dag_id,
                    task_id,
                    resp.status,
                    body[:200],
                )
            else:
                log.info("Slack failure notification sent for %s.%s", dag_id, task_id)
    except Exception:
        log.exception("Failed to send Slack notification for %s.%s", dag_id, task_id)


def dbt_kpo_failure_callback(context: dict) -> None:
    """Handle dbt KubernetesPodOperator failures.

    When the pod exits non-zero because of a dbt error, the in-pod wrapper
    script already posted a detailed Slack notification.  In that case we
    skip the Airflow-side notification to avoid duplicates.

    For all other failures (pod scheduling, OOM, image pull, etc.) we post a
    concise infrastructure error message.
    """
    import logging

    from airflow.models import Variable

    log = logging.getLogger(__name__)

    exception = context.get("exception")
    exc_str = str(exception) if exception else ""

    infra_indicators = (
        "ErrImagePull",
        "ImagePullBackOff",
        "PodLaunchFailed",
        "OOMKilled",
        "ContainerCreating",
        "CrashLoopBackOff",
        "no match for platform",
        "unable to start",
    )
    is_infra = any(indicator in exc_str for indicator in infra_indicators)

    if "returned a failure" in exc_str and not is_infra:
        log.info(
            "dbt KPO failed with pod exit code — wrapper already notified Slack. "
            "Skipping infrastructure callback."
        )
        return

    try:
        webhook_url = Variable.get("slack_webhook_url")
    except Exception:
        log.warning("Slack webhook URL not configured — skipping infrastructure notification.")
        return

    ti = context.get("task_instance")
    dag_id = ti.dag_id if ti else "unknown"
    task_id = ti.task_id if ti else "unknown"
    run_id = ti.run_id if ti else "unknown"
    execution_date = str(context.get("logical_date", ""))

    exc_text = exc_str[:1500] if exc_str else "Unknown infrastructure error"

    log_url = build_task_log_url(dag_id, run_id, task_id)

    blocks = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": f"Infrastructure Error: {dag_id}.{task_id}"},
        },
        {
            "type": "section",
            "fields": [
                {"type": "mrkdwn", "text": f"*DAG:*\n`{dag_id}`"},
                {"type": "mrkdwn", "text": f"*Task:*\n`{task_id}`"},
                {"type": "mrkdwn", "text": f"*Execution Date:*\n{execution_date}"},
                {"type": "mrkdwn", "text": f"*Run ID:*\n`{run_id}`"},
            ],
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Error:*\n```{exc_text}```",
            },
        },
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
        },
    ]

    payload = json.dumps({"blocks": blocks}).encode("utf-8")
    req = urllib.request.Request(
        webhook_url,
        data=payload,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=30):
            log.info("Slack infrastructure failure notification sent for %s.%s", dag_id, task_id)
    except Exception:
        log.exception("Failed to send Slack notification for %s.%s", dag_id, task_id)


def _resolve_templates(value: object, context: dict) -> object:
    r"""Resolve ``${ expr }`` templates in strings, dicts, and lists.

    Uses ``${ }`` delimiters (not ``{{ }}``) to avoid conflicts with
    Airflow's built-in Jinja templating engine.

    Supported expressions:

      Airflow-context based (depend on the DAG's data interval):
        ${ ds }            — data_interval_start as YYYY-MM-DD
        ${ ds_end }        — data_interval_end   as YYYY-MM-DD
        ${ ds_add(N) }     — data_interval_start + N days
        ${ ds_end_add(N) } — data_interval_end   + N days

      Wall-clock based (always use current UTC time, ignoring Airflow context):
        ${ yesterday }     — UTC today minus 1 day
        ${ today }         — UTC today
        ${ days_ago(N) }   — UTC today minus N days

    Non-string values and strings without templates pass through unchanged.
    """
    import re
    from datetime import date, timedelta

    if isinstance(value, dict):
        return {k: _resolve_templates(v, context) for k, v in value.items()}
    if isinstance(value, list):
        return [_resolve_templates(v, context) for v in value]
    if not isinstance(value, str) or "${" not in value:
        return value

    ds = context.get("data_interval_start")
    ds_end = context.get("data_interval_end")
    utc_today = date.today()

    def _replace(match: re.Match) -> str:
        expr = match.group(1).strip()
        if expr == "yesterday":
            return (utc_today - timedelta(days=1)).isoformat()
        if expr == "today":
            return utc_today.isoformat()
        days_ago_match = re.match(r"^days_ago\(\s*(\d+)\s*\)$", expr)
        if days_ago_match:
            return (utc_today - timedelta(days=int(days_ago_match.group(1)))).isoformat()
        if expr == "ds":
            if ds is None:
                raise RuntimeError(
                    "Template ${ ds } requires Airflow context (data_interval_start)."
                )
            return ds.strftime("%Y-%m-%d")
        if expr == "ds_end":
            if ds_end is None:
                raise RuntimeError(
                    "Template ${ ds_end } requires Airflow context (data_interval_end)."
                )
            return ds_end.strftime("%Y-%m-%d")
        add_match = re.match(r"^ds_add\(\s*(-?\d+)\s*\)$", expr)
        if add_match:
            if ds is None:
                raise RuntimeError("Template ${ ds_add } requires Airflow context.")
            return (ds + timedelta(days=int(add_match.group(1)))).strftime("%Y-%m-%d")
        end_add_match = re.match(r"^ds_end_add\(\s*(-?\d+)\s*\)$", expr)
        if end_add_match:
            if ds_end is None:
                raise RuntimeError("Template ${ ds_end_add } requires Airflow context.")
            return (ds_end + timedelta(days=int(end_add_match.group(1)))).strftime("%Y-%m-%d")
        raise ValueError(f"Unknown template expression: ${{ {expr} }}")

    return re.sub(r"\$\{(.+?)\}", _replace, value)


class TemplatedCloudRunJobOperator(CloudRunExecuteJobOperator):
    """Resolve custom ${ ... } templates in Cloud Run overrides at runtime."""

    def execute(self, context: dict):
        if self.overrides:
            self.overrides = _resolve_templates(self.overrides, context)
        return super().execute(context)


def invoke_http_request(
    url: str,
    method: str = "POST",
    params: dict[str, object] | None = None,
    body: dict[str, object] | None = None,
    timeout_seconds: int = 3600,
    **context,
) -> dict[str, object]:
    """Send an authenticated HTTP request (Cloud Functions, Cloud Run services, any GCP endpoint).

    Uses an **ID token** (not an access token) for authentication, which is
    required by Cloud Run and Cloud Functions endpoints. The target URL is
    used as the token audience. ``${ ... }`` template expressions in ``params``
    and ``body`` are resolved from the Airflow context before the request.
    """
    from google.auth import compute_engine
    from google.auth.transport.requests import AuthorizedSession, Request

    id_credentials = compute_engine.IDTokenCredentials(
        request=Request(),
        target_audience=url,
        use_metadata_identity_endpoint=True,
    )
    session = AuthorizedSession(id_credentials)

    resolved_params = _resolve_templates(params, context) if params else {}
    resolved_body = _resolve_templates(body, context) if body else {}

    if method.upper() == "GET":
        response = session.get(url, params=resolved_params, timeout=timeout_seconds)
    else:
        request_url = url
        if resolved_params:
            from urllib.parse import urlencode

            request_url = f"{url}?{urlencode(resolved_params)}"
        response = session.post(request_url, json=resolved_body, timeout=timeout_seconds)

    if response.status_code >= 400:
        raise RuntimeError(
            f"HTTP request failed: status={response.status_code}, url={url}, body={response.text}"
        )

    try:
        return response.json()
    except ValueError:
        return {"status": "ok", "body": response.text}


def trigger_fivetran_sync(
    connector_id: str,
    connection_id: str = "fivetran_default",
    poll_interval_seconds: int = 30,
    timeout_seconds: int = 7200,
    resync_scope: dict[str, list[str]] | None = None,
) -> None:
    """Trigger a Fivetran connector sync and block until it finishes.

    Connection requirements (Airflow connection):
      conn_type : http
      host      : https://api.fivetran.com
      login     : Fivetran API Key
      password  : Fivetran API Secret

    By default this triggers a normal, connection-wide incremental sync
    (``POST /force``). When ``resync_scope`` is provided it instead triggers a
    historical re-sync of specific tables (``POST /schemas/tables/resync``).
    The scope is a map of schema config name to table config names.

    The function records ``succeeded_at`` before triggering, then polls until
    the value changes (a new sync completed) or ``failed_at`` advances.
    """
    import logging

    log = logging.getLogger(__name__)

    conn = BaseHook.get_connection(connection_id)
    base_url = (conn.host or "api.fivetran.com").rstrip("/")
    if not base_url.startswith("http://") and not base_url.startswith("https://"):
        base_url = f"https://{base_url}"
    api_key = conn.login or ""
    api_secret = conn.password or ""
    if not api_key or not api_secret:
        raise ValueError(
            f"Connection '{connection_id}' requires login=<API key> and password=<API secret>."
        )

    import base64

    basic_token = base64.b64encode(f"{api_key}:{api_secret}".encode()).decode()

    def _api(method: str, path: str, body: dict | None = None) -> dict:
        url = f"{base_url}{path}"
        data = json.dumps(body).encode("utf-8") if body else None
        req = urllib.request.Request(url, method=method, data=data)
        req.add_header("Authorization", f"Basic {basic_token}")
        req.add_header("Content-Type", "application/json")
        req.add_header("Accept", "application/json")
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            details = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Fivetran API {method} {path} failed: status={exc.code}, body={details}"
            ) from exc

    connector = _api("GET", f"/v1/connectors/{connector_id}")
    data = connector.get("data", {})
    prev_succeeded = data.get("succeeded_at") or ""
    prev_failed = data.get("failed_at") or ""
    log.info("Connector %s — last succeeded_at=%s, failed_at=%s", connector_id, prev_succeeded, prev_failed)

    if resync_scope:
        _api("POST", f"/v1/connectors/{connector_id}/schemas/tables/resync", body=resync_scope)
        log.info("Historical table re-sync triggered for connector %s (scope=%s)", connector_id, resync_scope)
    else:
        _api("POST", f"/v1/connectors/{connector_id}/force")
        log.info("Full connector sync triggered for connector %s", connector_id)

    started_at = time.time()
    while True:
        if time.time() - started_at > timeout_seconds:
            raise TimeoutError(f"Timed out waiting for Fivetran sync: connector_id={connector_id}")
        time.sleep(poll_interval_seconds)

        status = _api("GET", f"/v1/connectors/{connector_id}")
        sdata = status.get("data", {})
        cur_succeeded = sdata.get("succeeded_at") or ""
        cur_failed = sdata.get("failed_at") or ""
        sync_state = sdata.get("status", {}).get("sync_state", "")

        log.info(
            "Polling connector %s — sync_state=%s, succeeded_at=%s, failed_at=%s",
            connector_id,
            sync_state,
            cur_succeeded,
            cur_failed,
        )

        if cur_failed and cur_failed > prev_failed:
            raise RuntimeError(
                f"Fivetran sync failed for connector_id={connector_id}: failed_at={cur_failed}"
            )

        if cur_succeeded and cur_succeeded > prev_succeeded:
            log.info("Fivetran sync completed for connector %s", connector_id)
            return


def trigger_hightouch_sync(
    sync_id: int,
    connection_id: str = "hightouch_default",
    wait_for_completion: bool = True,
    poll_interval_seconds: int = 30,
    timeout_seconds: int = 7200,
    error_on_warning: bool = False,
) -> None:
    """Trigger a Hightouch sync via REST API.

    Connection requirements:
      conn_type : http
      host      : https://api.hightouch.com
      password  : API key
    """
    conn = BaseHook.get_connection(connection_id)
    host = conn.host or ""
    if not host:
        raise ValueError(f"Connection '{connection_id}' has no host configured.")
    base_url = host.rstrip("/")
    if not base_url.startswith("http://") and not base_url.startswith("https://"):
        scheme = conn.schema or "https"
        base_url = f"{scheme}://{base_url}"

    api_key = conn.password or ""
    if not api_key:
        raise ValueError(f"Connection '{connection_id}' requires password=<api_key>.")

    headers = {
        "Authorization": f"Bearer {api_key}",
        "Content-Type": "application/json",
    }
    trigger_url = f"{base_url}/api/v1/syncs/{sync_id}/trigger"
    trigger_request = urllib.request.Request(
        url=trigger_url,
        method="POST",
        data=json.dumps({}).encode("utf-8"),
        headers=headers,
    )

    try:
        with urllib.request.urlopen(trigger_request, timeout=120) as response:
            response_body = response.read().decode("utf-8") if response.readable() else ""
    except urllib.error.HTTPError as exc:
        details = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(
            f"Hightouch sync trigger failed for sync_id={sync_id}: status={exc.code}, body={details}"
        ) from exc

    if not wait_for_completion:
        return

    run_id = None
    if response_body:
        try:
            payload = json.loads(response_body)
            run_id = (
                payload.get("runId")
                or payload.get("run_id")
                or payload.get("id")
                or (payload.get("data") or {}).get("id")
            )
        except json.JSONDecodeError:
            run_id = None

    if not run_id:
        raise RuntimeError(
            "Hightouch trigger response did not include a run id, "
            "so synchronous wait is not possible. Set wait_for_completion=false."
        )

    started_at = time.time()
    status_url = f"{base_url}/api/v1/syncs/{sync_id}/runs?runId={run_id}&limit=1&orderBy=createdAt"
    while True:
        status_request = urllib.request.Request(
            url=status_url,
            method="GET",
            headers={"Authorization": f"Bearer {api_key}"},
        )
        try:
            with urllib.request.urlopen(status_request, timeout=120) as response:
                body = response.read().decode("utf-8") if response.readable() else "[]"
        except urllib.error.HTTPError as exc:
            details = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(
                f"Hightouch run status polling failed for sync_id={sync_id}, run_id={run_id}: "
                f"status={exc.code}, body={details}"
            ) from exc

        try:
            status_payload = json.loads(body)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Invalid JSON from Hightouch run status endpoint: {body}") from exc

        if isinstance(status_payload, list):
            runs = status_payload
        elif isinstance(status_payload, dict) and "data" in status_payload:
            runs = status_payload["data"]
        else:
            runs = [status_payload]

        if not runs:
            if time.time() - started_at > timeout_seconds:
                raise TimeoutError(
                    f"Timed out waiting for Hightouch sync run to appear: "
                    f"sync_id={sync_id}, run_id={run_id}."
                )
            time.sleep(poll_interval_seconds)
            continue

        run = runs[0] if isinstance(runs, list) else runs
        status = (run.get("status") or "").lower()

        if status in {"success"}:
            return
        if status in {"warning"}:
            if error_on_warning:
                raise RuntimeError(
                    f"Hightouch sync completed with warning for sync_id={sync_id}, run_id={run_id}."
                )
            return
        if status in {"failed", "cancelled", "aborted", "interrupted"}:
            error_msg = run.get("error", "")
            raise RuntimeError(
                f"Hightouch sync failed with status='{status}' for sync_id={sync_id}, "
                f"run_id={run_id}. Error: {error_msg}"
            )

        if time.time() - started_at > timeout_seconds:
            raise TimeoutError(
                f"Timed out waiting for Hightouch sync completion: sync_id={sync_id}, run_id={run_id}."
            )
        time.sleep(poll_interval_seconds)


def trigger_dag_run_if_morning_callable(
    target_dag_id: str,
    timezone: str = "Europe/Berlin",
    run_only_when_hour: list[int] | None = None,
    conf: dict | None = None,
    **context: object,
) -> None:
    """Trigger a DAG only when the current run's logical-date hour is in run_only_when_hour.

    Used to run a downstream DAG only when the parent run's local hour matches
    (e.g. late-phase triggers from a multi-schedule parent DAG).
    """
    import logging
    from zoneinfo import ZoneInfo

    from airflow.operators.trigger_dagrun import TriggerDagRunOperator

    log = logging.getLogger(__name__)
    run_only_when_hour = run_only_when_hour or [8]
    logical_date = context.get("logical_date") or context.get("execution_date")
    if not logical_date:
        log.warning("No logical_date in context — skipping trigger for %s", target_dag_id)
        return

    if hasattr(logical_date, "astimezone"):
        dt = logical_date.astimezone(ZoneInfo(timezone))
    else:
        if logical_date.tzinfo is None:
            logical_date = logical_date.replace(tzinfo=ZoneInfo("Europe/Berlin"))
        dt = logical_date.astimezone(ZoneInfo(timezone))

    if dt.hour not in run_only_when_hour:
        log.info(
            "Skipping trigger for %s: hour=%s not in %s (timezone=%s)",
            target_dag_id,
            dt.hour,
            run_only_when_hour,
            timezone,
        )
        return

    log.info("Triggering %s (morning run: hour=%s)", target_dag_id, dt.hour)
    op = TriggerDagRunOperator(
        task_id="__trigger__",
        trigger_dag_id=target_dag_id,
        conf=conf,
        wait_for_completion=False,
    )
    op.execute(context)
