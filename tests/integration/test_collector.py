"""
Integration tests against mocked AWS (moto).
These run without LocalStack — moto intercepts all boto3 calls.
"""
import pytest
import boto3
from moto import mock_aws

from src.collector import MetricsCollector
from src.config import Settings
from src.models import AlarmState


@pytest.fixture
def settings():
    return Settings(
        aws_endpoint_url=None,  # moto handles everything
        aws_default_region="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )


@pytest.fixture
def sqs():
    return boto3.client("sqs", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")


@pytest.fixture
def cw():
    return boto3.client("cloudwatch", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test")


class TestSQSCollection:
    @mock_aws
    def test_empty_queue(self, settings, sqs):
        sqs.create_queue(QueueName="test-queue")
        m = MetricsCollector(settings).collect()
        assert len(m.queues) == 1
        assert m.queues[0].queue_name == "test-queue"
        assert m.queues[0].approximate_number_of_messages == 0

    @mock_aws
    def test_queue_with_messages(self, settings, sqs):
        url = sqs.create_queue(QueueName="order-queue")["QueueUrl"]
        for i in range(5):
            sqs.send_message(QueueUrl=url, MessageBody=f"msg-{i}")
        m = MetricsCollector(settings).collect()
        q = next(q for q in m.queues if q.queue_name == "order-queue")
        assert q.approximate_number_of_messages == 5

    @mock_aws
    def test_detects_dlq(self, settings, sqs):
        sqs.create_queue(QueueName="my-queue-dlq")
        m = MetricsCollector(settings).collect()
        dlqs = [q for q in m.queues if q.is_dlq]
        assert len(dlqs) == 1

    @mock_aws
    def test_dlq_messages_counted_separately(self, settings, sqs):
        url_main = sqs.create_queue(QueueName="q")["QueueUrl"]
        url_dlq  = sqs.create_queue(QueueName="q-dlq")["QueueUrl"]
        for i in range(3):
            sqs.send_message(QueueUrl=url_main, MessageBody=f"m{i}")
        for i in range(2):
            sqs.send_message(QueueUrl=url_dlq, MessageBody=f"d{i}")
        m = MetricsCollector(settings).collect()
        assert m.total_queued_messages == 3
        assert m.total_dlq_messages == 2


class TestAlarmCollection:
    @mock_aws
    def test_collects_alarms(self, settings, cw):
        cw.put_metric_alarm(
            AlarmName="test-alarm",
            MetricName="ApproximateNumberOfMessages",
            Namespace="AWS/SQS",
            Period=300,
            EvaluationPeriods=1,
            Threshold=100,
            ComparisonOperator="GreaterThanThreshold",
            Statistic="Maximum",
        )
        m = MetricsCollector(settings).collect()
        assert any(a.alarm_name == "test-alarm" for a in m.alarms)

    @mock_aws
    def test_active_alarm_sets_health_to_alarm(self, settings, cw):
        cw.put_metric_alarm(
            AlarmName="firing",
            MetricName="Errors",
            Namespace="AWS/Lambda",
            Period=60,
            EvaluationPeriods=1,
            Threshold=5,
            ComparisonOperator="GreaterThanThreshold",
            Statistic="Sum",
        )
        cw.set_alarm_state(AlarmName="firing", StateValue="ALARM", StateReason="testing")
        m = MetricsCollector(settings).collect()
        assert m.overall_health == AlarmState.ALARM
        assert len(m.active_alarms) == 1

    @mock_aws
    def test_no_resources_is_healthy(self, settings):
        m = MetricsCollector(settings).collect()
        assert m.overall_health == AlarmState.OK
