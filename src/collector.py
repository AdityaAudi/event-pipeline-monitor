import logging
from datetime import datetime, timedelta, timezone
from typing import Optional

import boto3
from botocore.exceptions import ClientError

from src.config import Settings
from src.models import AlarmState, CloudWatchAlarm, LambdaMetrics, PipelineMetrics, QueueMetrics

logger = logging.getLogger(__name__)


def _make_client(service: str, settings: Settings):
    kwargs = {
        "region_name": settings.aws_default_region,
        "aws_access_key_id": settings.aws_access_key_id,
        "aws_secret_access_key": settings.aws_secret_access_key,
    }
    if settings.aws_endpoint_url:
        kwargs["endpoint_url"] = settings.aws_endpoint_url
    return boto3.client(service, **kwargs)


class MetricsCollector:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.sqs = _make_client("sqs", settings)
        self.cloudwatch = _make_client("cloudwatch", settings)
        self.lambda_client = _make_client("lambda", settings)

    def collect(self) -> PipelineMetrics:
        queues = self._collect_all_queues()
        lambdas = self._collect_all_lambdas()
        alarms = self._collect_alarms()

        snapshot = PipelineMetrics(queues=queues, lambdas=lambdas, alarms=alarms)
        logger.info(
            "collected %d queues, %d lambdas, %d alarms (%d firing)",
            len(queues), len(lambdas), len(alarms), len(snapshot.active_alarms),
        )
        return snapshot

    # --- SQS ---

    def _collect_all_queues(self) -> list[QueueMetrics]:
        try:
            urls = (
                self._urls_for_names(self.settings.queue_names)
                if self.settings.queue_names
                else self._list_all_queue_urls()
            )
        except ClientError as e:
            logger.error("couldn't list queues: %s", e)
            return []

        result = []
        for url in urls:
            try:
                result.append(self._collect_queue(url))
            except ClientError as e:
                logger.warning("skipping queue %s: %s", url, e)
        return result

    def _list_all_queue_urls(self) -> list[str]:
        pages = self.sqs.get_paginator("list_queues").paginate()
        return [url for page in pages for url in page.get("QueueUrls", [])]

    def _urls_for_names(self, names: list[str]) -> list[str]:
        urls = []
        for name in names:
            try:
                urls.append(self.sqs.get_queue_url(QueueName=name)["QueueUrl"])
            except ClientError:
                logger.warning("queue not found: %s", name)
        return urls

    def _collect_queue(self, queue_url: str) -> QueueMetrics:
        attrs = self.sqs.get_queue_attributes(
            QueueUrl=queue_url, AttributeNames=["All"]
        )["Attributes"]

        name = queue_url.split("/")[-1]
        is_dlq = name.lower().endswith("-dlq") or "dead" in name.lower()
        sent, deleted = self._sqs_throughput(name)

        return QueueMetrics(
            queue_name=name,
            queue_url=queue_url,
            is_dlq=is_dlq,
            approximate_number_of_messages=int(attrs.get("ApproximateNumberOfMessages", 0)),
            approximate_number_not_visible=int(attrs.get("ApproximateNumberOfMessagesNotVisible", 0)),
            approximate_age_of_oldest_message_seconds=int(attrs.get("ApproximateAgeOfOldestMessage", 0)),
            number_of_messages_sent_last_5min=sent,
            number_of_messages_deleted_last_5min=deleted,
        )

    def _sqs_throughput(self, queue_name: str) -> tuple[int, int]:
        end = datetime.now(timezone.utc)
        start = end - timedelta(minutes=5)

        def _get(metric: str) -> int:
            try:
                resp = self.cloudwatch.get_metric_statistics(
                    Namespace="AWS/SQS",
                    MetricName=metric,
                    Dimensions=[{"Name": "QueueName", "Value": queue_name}],
                    StartTime=start,
                    EndTime=end,
                    Period=300,
                    Statistics=["Sum"],
                )
                pts = resp.get("Datapoints", [])
                return int(pts[0]["Sum"]) if pts else 0
            except ClientError:
                return 0

        return _get("NumberOfMessagesSent"), _get("NumberOfMessagesDeleted")

    # --- Lambda ---

    def _collect_all_lambdas(self) -> list[LambdaMetrics]:
        try:
            names = (
                self.settings.lambda_names
                if self.settings.lambda_names
                else self._list_all_lambda_names()
            )
        except ClientError as e:
            logger.error("couldn't list lambdas: %s", e)
            return []

        result = []
        for name in names:
            try:
                result.append(self._collect_lambda(name))
            except ClientError as e:
                logger.warning("skipping lambda %s: %s", name, e)
        return result

    def _list_all_lambda_names(self) -> list[str]:
        pages = self.lambda_client.get_paginator("list_functions").paginate()
        return [fn["FunctionName"] for page in pages for fn in page.get("Functions", [])]

    def _collect_lambda(self, name: str) -> LambdaMetrics:
        end = datetime.now(timezone.utc)
        start = end - timedelta(minutes=5)

        def _stat(metric: str, stat: str) -> float:
            try:
                resp = self.cloudwatch.get_metric_statistics(
                    Namespace="AWS/Lambda",
                    MetricName=metric,
                    Dimensions=[{"Name": "FunctionName", "Value": name}],
                    StartTime=start,
                    EndTime=end,
                    Period=300,
                    Statistics=[stat],
                )
                pts = resp.get("Datapoints", [])
                return float(pts[0][stat]) if pts else 0.0
            except ClientError:
                return 0.0

        runtime = "python3.11"
        try:
            runtime = self.lambda_client.get_function_configuration(
                FunctionName=name
            ).get("Runtime", runtime)
        except ClientError:
            pass

        return LambdaMetrics(
            function_name=name,
            runtime=runtime,
            invocations=int(_stat("Invocations", "Sum")),
            errors=int(_stat("Errors", "Sum")),
            throttles=int(_stat("Throttles", "Sum")),
            duration_p50_ms=_stat("Duration", "Average"),
            # LocalStack doesn't support p99 percentile stats so we use max as a proxy
            duration_p99_ms=_stat("Duration", "Maximum"),
            concurrent_executions=int(_stat("ConcurrentExecutions", "Maximum")),
        )

    # --- CloudWatch alarms ---

    def _collect_alarms(self) -> list[CloudWatchAlarm]:
        try:
            alarms = []
            for page in self.cloudwatch.get_paginator("describe_alarms").paginate(AlarmTypes=["MetricAlarm"]):
                for raw in page.get("MetricAlarms", []):
                    alarms.append(self._parse_alarm(raw))
            return alarms
        except ClientError as e:
            logger.error("couldn't fetch alarms: %s", e)
            return []

    @staticmethod
    def _parse_alarm(raw: dict) -> CloudWatchAlarm:
        state_map = {
            "OK": AlarmState.OK,
            "ALARM": AlarmState.ALARM,
            "INSUFFICIENT_DATA": AlarmState.INSUFFICIENT_DATA,
        }
        return CloudWatchAlarm(
            alarm_name=raw["AlarmName"],
            alarm_description=raw.get("AlarmDescription"),
            state=state_map.get(raw["StateValue"], AlarmState.INSUFFICIENT_DATA),
            metric_name=raw.get("MetricName", ""),
            namespace=raw.get("Namespace", ""),
            threshold=float(raw.get("Threshold", 0)),
            comparison_operator=raw.get("ComparisonOperator", ""),
            state_updated_at=raw.get("StateUpdatedTimestamp"),
            reason=raw.get("StateReason"),
        )

    def push_custom_metric(
        self,
        namespace: str,
        metric_name: str,
        value: float,
        unit: str = "Count",
        dimensions: Optional[list[dict]] = None,
    ) -> None:
        datum: dict = {
            "MetricName": metric_name,
            "Value": value,
            "Unit": unit,
            "Timestamp": datetime.now(timezone.utc),
        }
        if dimensions:
            datum["Dimensions"] = dimensions
        self.cloudwatch.put_metric_data(Namespace=namespace, MetricData=[datum])
