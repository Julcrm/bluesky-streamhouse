"""
Failure alerts by email (Resend, as velib) and push (Pushover), shared by both code
locations: each builds its own sensor over its own jobs. No job import here, so the Spark
branch's code location does not load the DuckDB branch's dbt project.
"""

import html
from collections.abc import Sequence

import requests
from dagster import (
    DefaultSensorStatus,
    RunFailureSensorContext,
    SensorDefinition,
    run_failure_sensor,
)
from dagster._core.definitions.unresolved_asset_job_definition import (
    UnresolvedAssetJobDefinition,
)

from src import config


def send_email(subject: str, body_html: str) -> bool:
    """Send an alert through the Resend API; False when alerts are not configured."""
    if not config.RESEND_API_KEY or not config.ALERT_EMAIL:
        return False
    response = requests.post(
        "https://api.resend.com/emails",
        headers={"Authorization": f"Bearer {config.RESEND_API_KEY}"},
        json={
            "from": config.ALERT_FROM,
            "to": [config.ALERT_EMAIL],
            "subject": f"Bluesky Streamhouse - {subject}",
            "html": body_html,
        },
        timeout=10,
    )
    response.raise_for_status()
    return True


def send_push(title: str, message: str) -> bool:
    """Send a Pushover notification; False when push is not configured."""
    if not config.PUSHOVER_TOKEN or not config.PUSHOVER_USER:
        return False
    response = requests.post(
        "https://api.pushover.net/1/messages.json",
        data={
            "token": config.PUSHOVER_TOKEN,
            "user": config.PUSHOVER_USER,
            # Pushover's limits: 250 characters of title, 1024 of message
            "title": f"Bluesky Streamhouse - {title}"[:250],
            "message": message[:1024],
        },
        timeout=10,
    )
    response.raise_for_status()
    return True


def send_alert(subject: str, text: str, body_html: str) -> bool:
    """Push and email; False when neither is configured. A failing push still emails."""
    try:
        pushed = send_push(subject, text)
    finally:
        emailed = send_email(subject, body_html)
    return pushed or emailed


def send_failure_email(run_id: str, job_name: str, error: str) -> bool:
    """Alert for a failed run (push and email); False when alerts are not configured."""
    return send_alert(
        f"{job_name} failed",
        f"Run {run_id}\n{error}",
        "<h2>Pipeline failure detected</h2>"
        f"<p><strong>Job:</strong> {html.escape(job_name)}</p>"
        f"<p><strong>Run ID:</strong> {html.escape(run_id)}</p>"
        f"<pre>{html.escape(error)}</pre>",
    )


def failure_alert_sensor(
    name: str, jobs: Sequence[UnresolvedAssetJobDefinition]
) -> SensorDefinition:
    """Push and email on any failed run of `jobs`."""

    @run_failure_sensor(
        name=name, monitored_jobs=list(jobs), default_status=DefaultSensorStatus.RUNNING
    )
    def _sensor(context: RunFailureSensorContext) -> None:
        error = context.failure_event.message if context.failure_event else "Unknown error"
        if not send_failure_email(context.dagster_run.run_id, context.dagster_run.job_name, error):
            context.log.warning("Neither Resend nor Pushover configured: failure alert not sent")

    return _sensor
