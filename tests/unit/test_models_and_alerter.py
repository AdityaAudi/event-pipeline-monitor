import pytest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from src.config import Settings
from src.models import Alert, AlertSeverity, AlarmState, LambdaMetrics, PipelineMetrics, QueueMetrics, CloudWatchAlarm
from src.alerter import Alerter


# helpers

def make_settings(**overrides) -> Settings:
    base = dict(
        aws_endpoint_url="http://localhost:4566",
        aws_default_region="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        sqs_depth_threshold=100,
        dlq_depth_threshold=1,
        lambda_error_rate_threshold=5.0,
        lambda_duration_threshold_ms=3000,
        poll_interval_seconds=30,
    )
    base.update(overrides)
    return Settings(**base)


# --- model tests ---

class TestQueueMetrics:
    def test_dlq_by_suffix(self):
        q = QueueMetrics(queue_name="my-queue-dlq", queue_url="u")
        assert q.is_dlq

    def test_dlq_by_dead_in_name(self):
        q = QueueMetrics(queue_name="dead-letters", queue_url="u")
        assert q.is_dlq

    def test_not_dlq(self):
        q = QueueMetrics(queue_name="order-queue", queue_url="u")
        assert not q.is_dlq

    def test_throughput(self):
        q = QueueMetrics(queue_name="q", queue_url="u", number_of_messages_sent_last_5min=100)
        assert q.throughput_per_min == 20.0

    def test_is_backed_up(self):
        q = QueueMetrics(queue_name="q-dlq", queue_url="u", approximate_number_of_messages=3)
        assert q.is_backed_up

    def test_not_backed_up_if_empty(self):
        q = QueueMetrics(queue_name="q-dlq", queue_url="u", approximate_number_of_messages=0)
        assert not q.is_backed_up


class TestLambdaMetrics:
    def test_error_rate_no_invocations(self):
        assert LambdaMetrics(function_name="f").error_rate_pct == 0.0

    def test_error_rate(self):
        fn = LambdaMetrics(function_name="f", invocations=100, errors=10)
        assert fn.error_rate_pct == 10.0

    def test_success_rate(self):
        fn = LambdaMetrics(function_name="f", invocations=100, errors=5)
        assert fn.success_rate_pct == 95.0


class TestPipelineMetrics:
    def _snapshot(self):
        return PipelineMetrics(queues=[
            QueueMetrics(queue_name="q1", queue_url="u1", approximate_number_of_messages=10),
            QueueMetrics(queue_name="q1-dlq", queue_url="u2", approximate_number_of_messages=3),
            QueueMetrics(queue_name="q2", queue_url="u3", approximate_number_of_messages=5),
        ])

    def test_total_queued_excludes_dlq(self):
        assert self._snapshot().total_queued_messages == 15

    def test_total_dlq(self):
        assert self._snapshot().total_dlq_messages == 3

    def test_health_alarm_when_dlq_has_messages(self):
        assert self._snapshot().overall_health == AlarmState.ALARM

    def test_health_ok_when_clean(self):
        m = PipelineMetrics(queues=[QueueMetrics(queue_name="q", queue_url="u")])
        assert m.overall_health == AlarmState.OK

    def test_active_alarms(self):
        alarm = CloudWatchAlarm(alarm_name="a", state=AlarmState.ALARM, metric_name="x", namespace="y", threshold=10, comparison_operator="GT")
        m = PipelineMetrics(alarms=[alarm])
        assert len(m.active_alarms) == 1


class TestSlackPayload:
    def test_payload_has_expected_keys(self):
        a = Alert(severity=AlertSeverity.CRITICAL, title="t", message="m", metric_name="M",
                  current_value=500, threshold=100, resource_name="q", resource_type="sqs_queue")
        p = a.to_slack_payload("App")
        assert "App" in p["text"]
        assert "🔴" in p["text"]
        assert p["attachments"][0]["color"] == "#FF0000"


# --- alerter tests ---

class TestAlerter:
    def setup_method(self):
        with patch("boto3.client"):
            self.alerter = Alerter(make_settings())

    def test_dlq_alert_fires(self):
        q = QueueMetrics(queue_name="q-dlq", queue_url="u", approximate_number_of_messages=1)
        alerts = self.alerter._check_queue(q)
        assert len(alerts) == 1
        assert alerts[0].severity == AlertSeverity.CRITICAL

    def test_dlq_no_alert_when_empty(self):
        q = QueueMetrics(queue_name="q-dlq", queue_url="u", approximate_number_of_messages=0)
        assert self.alerter._check_queue(q) == []

    def test_queue_warning(self):
        q = QueueMetrics(queue_name="q", queue_url="u", approximate_number_of_messages=150)
        alerts = self.alerter._check_queue(q)
        assert alerts[0].severity == AlertSeverity.WARNING

    def test_queue_critical_at_5x(self):
        q = QueueMetrics(queue_name="q", queue_url="u", approximate_number_of_messages=600)
        alerts = self.alerter._check_queue(q)
        assert alerts[0].severity == AlertSeverity.CRITICAL

    def test_no_alert_under_threshold(self):
        q = QueueMetrics(queue_name="q", queue_url="u", approximate_number_of_messages=50)
        assert self.alerter._check_queue(q) == []

    def test_lambda_error_alert(self):
        fn = LambdaMetrics(function_name="f", invocations=100, errors=10)
        alerts = self.alerter._check_lambda(fn)
        assert any(a.metric_name == "ErrorRate" for a in alerts)

    def test_lambda_no_alert_below_threshold(self):
        fn = LambdaMetrics(function_name="f", invocations=100, errors=3)
        error_alerts = [a for a in self.alerter._check_lambda(fn) if a.metric_name == "ErrorRate"]
        assert error_alerts == []

    def test_lambda_throttle_alert(self):
        fn = LambdaMetrics(function_name="f", throttles=5)
        assert any(a.metric_name == "Throttles" for a in self.alerter._check_lambda(fn))

    def test_lambda_duration_alert(self):
        fn = LambdaMetrics(function_name="f", duration_p99_ms=5000)
        assert any(a.metric_name == "DurationP99" for a in self.alerter._check_lambda(fn))

    def test_dedup_suppresses_second_alert(self):
        q = QueueMetrics(queue_name="q-dlq", queue_url="u", approximate_number_of_messages=5)
        assert len(self.alerter._check_queue(q)) == 1
        assert len(self.alerter._check_queue(q)) == 0  # suppressed

    def test_alert_refires_after_cooldown(self):
        from freezegun import freeze_time
        q = QueueMetrics(queue_name="q-dlq", queue_url="u", approximate_number_of_messages=5)
        with freeze_time("2025-01-01 12:00:00"):
            assert len(self.alerter._check_queue(q)) == 1
        with freeze_time("2025-01-01 12:11:00"):  # past 10-min cooldown
            assert len(self.alerter._check_queue(q)) == 1
