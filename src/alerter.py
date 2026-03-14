import logging
from datetime import datetime, timedelta, timezone
from typing import Optional

import boto3
import httpx
from botocore.exceptions import ClientError

from src.config import Settings
from src.models import Alert, AlertSeverity, LambdaMetrics, PipelineMetrics, QueueMetrics

logger = logging.getLogger(__name__)

# don't re-fire the same alert more than once every N minutes
COOLDOWN_MINUTES = 10


class Alerter:
    def __init__(self, settings: Settings, sns_topic_arn: Optional[str] = None):
        self.settings = settings
        self.sns_topic_arn = sns_topic_arn
        self._last_fired: dict[str, datetime] = {}

        kwargs = {
            "region_name": settings.aws_default_region,
            "aws_access_key_id": settings.aws_access_key_id,
            "aws_secret_access_key": settings.aws_secret_access_key,
        }
        if settings.aws_endpoint_url:
            kwargs["endpoint_url"] = settings.aws_endpoint_url
        self._sns = boto3.client("sns", **kwargs)

    def evaluate_and_alert(self, metrics: PipelineMetrics) -> list[Alert]:
        fired: list[Alert] = []

        for queue in metrics.queues:
            fired.extend(self._check_queue(queue))
        for fn in metrics.lambdas:
            fired.extend(self._check_lambda(fn))

        for alert in fired:
            self._send(alert)

        return fired

    def send_test_alert(self) -> Alert:
        alert = Alert(
            severity=AlertSeverity.INFO,
            title="Test alert — monitor is working",
            message="If you're seeing this in Slack, alerts are configured correctly.",
            metric_name="test",
            current_value=1,
            threshold=0,
            resource_name="self-test",
            resource_type="system",
        )
        self._send(alert, bypass_cooldown=True)
        return alert

    # --- threshold checks ---

    def _check_queue(self, q: QueueMetrics) -> list[Alert]:
        alerts = []

        if q.is_dlq and q.approximate_number_of_messages >= self.settings.dlq_depth_threshold:
            alerts.append(Alert(
                severity=AlertSeverity.CRITICAL,
                title=f"DLQ has messages — {q.queue_name}",
                message=(
                    f"{q.approximate_number_of_messages} messages in `{q.queue_name}`. "
                    f"Something upstream is failing. Check Lambda errors."
                ),
                metric_name="ApproximateNumberOfMessages",
                current_value=q.approximate_number_of_messages,
                threshold=self.settings.dlq_depth_threshold,
                resource_name=q.queue_name,
                resource_type="dlq",
            ))

        elif not q.is_dlq and q.approximate_number_of_messages > self.settings.sqs_depth_threshold:
            sev = (
                AlertSeverity.CRITICAL
                if q.approximate_number_of_messages > self.settings.sqs_depth_threshold * 5
                else AlertSeverity.WARNING
            )
            alerts.append(Alert(
                severity=sev,
                title=f"Queue backed up — {q.queue_name}",
                message=(
                    f"{q.approximate_number_of_messages} messages queued "
                    f"(threshold: {self.settings.sqs_depth_threshold}). "
                    f"Oldest message is {q.approximate_age_of_oldest_message_seconds}s old. "
                    f"Consumer may be down or under-scaled."
                ),
                metric_name="ApproximateNumberOfMessages",
                current_value=q.approximate_number_of_messages,
                threshold=self.settings.sqs_depth_threshold,
                resource_name=q.queue_name,
                resource_type="sqs_queue",
            ))

        return [a for a in alerts if self._should_fire(a)]

    def _check_lambda(self, fn: LambdaMetrics) -> list[Alert]:
        alerts = []

        if fn.error_rate_pct > self.settings.lambda_error_rate_threshold:
            sev = AlertSeverity.CRITICAL if fn.error_rate_pct > 25 else AlertSeverity.WARNING
            alerts.append(Alert(
                severity=sev,
                title=f"Lambda errors elevated — {fn.function_name}",
                message=(
                    f"{fn.error_rate_pct:.1f}% error rate "
                    f"({fn.errors}/{fn.invocations} invocations). "
                    f"Throttles: {fn.throttles}. Check CloudWatch Logs."
                ),
                metric_name="ErrorRate",
                current_value=fn.error_rate_pct,
                threshold=self.settings.lambda_error_rate_threshold,
                resource_name=fn.function_name,
                resource_type="lambda_function",
            ))

        if fn.duration_p99_ms > self.settings.lambda_duration_threshold_ms:
            alerts.append(Alert(
                severity=AlertSeverity.WARNING,
                title=f"Lambda slow — {fn.function_name}",
                message=(
                    f"p99 duration {fn.duration_p99_ms:.0f}ms "
                    f"(threshold: {self.settings.lambda_duration_threshold_ms}ms). "
                    f"Average: {fn.duration_p50_ms:.0f}ms. "
                    f"May hit timeout if this continues."
                ),
                metric_name="DurationP99",
                current_value=fn.duration_p99_ms,
                threshold=self.settings.lambda_duration_threshold_ms,
                resource_name=fn.function_name,
                resource_type="lambda_function",
            ))

        if fn.throttles > 0:
            alerts.append(Alert(
                severity=AlertSeverity.WARNING,
                title=f"Lambda throttling — {fn.function_name}",
                message=f"Throttled {fn.throttles}x in the last 5 min. Consider requesting a concurrency increase.",
                metric_name="Throttles",
                current_value=fn.throttles,
                threshold=0,
                resource_name=fn.function_name,
                resource_type="lambda_function",
            ))

        return [a for a in alerts if self._should_fire(a)]

    # --- deduplication ---

    def _should_fire(self, alert: Alert) -> bool:
        key = f"{alert.resource_name}:{alert.metric_name}"
        last = self._last_fired.get(key)
        now = datetime.now(timezone.utc)
        if last and (now - last) < timedelta(minutes=COOLDOWN_MINUTES):
            return False
        self._last_fired[key] = now
        return True

    # --- dispatch ---

    def _send(self, alert: Alert, bypass_cooldown: bool = False) -> None:
        logger.warning("[%s] %s — %s=%.1f", alert.severity.upper(), alert.resource_name, alert.metric_name, alert.current_value)
        self._send_slack(alert)
        self._send_sns(alert)

    def _send_slack(self, alert: Alert) -> None:
        if not self.settings.slack_webhook_url:
            return
        try:
            r = httpx.post(self.settings.slack_webhook_url, json=alert.to_slack_payload(self.settings.app_name), timeout=5.0)
            r.raise_for_status()
        except httpx.HTTPError as e:
            logger.error("slack dispatch failed: %s", e)

    def _send_sns(self, alert: Alert) -> None:
        if not self.sns_topic_arn:
            return
        try:
            self._sns.publish(
                TopicArn=self.sns_topic_arn,
                Subject=f"[{alert.severity.upper()}] {alert.title}",
                Message=alert.message,
                MessageAttributes={
                    "severity": {"DataType": "String", "StringValue": alert.severity},
                    "resource": {"DataType": "String", "StringValue": alert.resource_name},
                },
            )
        except ClientError as e:
            logger.error("sns dispatch failed: %s", e)
