from datetime import datetime
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


class AlarmState(str, Enum):
    OK = "OK"
    ALARM = "ALARM"
    INSUFFICIENT_DATA = "INSUFFICIENT_DATA"


class AlertSeverity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class QueueMetrics(BaseModel):
    queue_name: str
    queue_url: str
    is_dlq: bool = False
    approximate_number_of_messages: int = 0
    approximate_number_not_visible: int = 0
    approximate_age_of_oldest_message_seconds: int = 0
    number_of_messages_sent_last_5min: int = 0
    number_of_messages_deleted_last_5min: int = 0
    alarm_state: AlarmState = AlarmState.OK
    collected_at: datetime = Field(default_factory=datetime.utcnow)

    @property
    def is_backed_up(self) -> bool:
        return self.is_dlq and self.approximate_number_of_messages > 0

    @property
    def throughput_per_min(self) -> float:
        return round(self.number_of_messages_sent_last_5min / 5, 2)


class LambdaMetrics(BaseModel):
    function_name: str
    runtime: str = "python3.11"
    invocations: int = 0
    errors: int = 0
    throttles: int = 0
    duration_p50_ms: float = 0.0
    duration_p99_ms: float = 0.0
    concurrent_executions: int = 0
    alarm_state: AlarmState = AlarmState.OK
    collected_at: datetime = Field(default_factory=datetime.utcnow)

    @property
    def error_rate_pct(self) -> float:
        if self.invocations == 0:
            return 0.0
        return round((self.errors / self.invocations) * 100, 2)

    @property
    def success_rate_pct(self) -> float:
        return round(100 - self.error_rate_pct, 2)


class CloudWatchAlarm(BaseModel):
    alarm_name: str
    alarm_description: Optional[str] = None
    state: AlarmState
    metric_name: str
    namespace: str
    threshold: float
    comparison_operator: str
    state_updated_at: Optional[datetime] = None
    reason: Optional[str] = None


class PipelineMetrics(BaseModel):
    collected_at: datetime = Field(default_factory=datetime.utcnow)
    queues: list[QueueMetrics] = []
    lambdas: list[LambdaMetrics] = []
    alarms: list[CloudWatchAlarm] = []

    @property
    def total_queued_messages(self) -> int:
        return sum(q.approximate_number_of_messages for q in self.queues if not q.is_dlq)

    @property
    def total_dlq_messages(self) -> int:
        return sum(q.approximate_number_of_messages for q in self.queues if q.is_dlq)

    @property
    def active_alarms(self) -> list[CloudWatchAlarm]:
        return [a for a in self.alarms if a.state == AlarmState.ALARM]

    @property
    def overall_health(self) -> AlarmState:
        if any(a.state == AlarmState.ALARM for a in self.alarms):
            return AlarmState.ALARM
        if self.total_dlq_messages > 0:
            return AlarmState.ALARM
        return AlarmState.OK


class Alert(BaseModel):
    severity: AlertSeverity
    title: str
    message: str
    metric_name: str
    current_value: float
    threshold: float
    resource_name: str
    resource_type: str
    triggered_at: datetime = Field(default_factory=datetime.utcnow)

    def to_slack_payload(self, app_name: str = "Pipeline Monitor") -> dict:
        emoji = {"critical": "🔴", "warning": "🟡", "info": "🔵"}[self.severity]
        color = {"critical": "#FF0000", "warning": "#FFA500", "info": "#0000FF"}[self.severity]

        return {
            "text": f"{emoji} *{app_name}* — {self.title}",
            "attachments": [
                {
                    "color": color,
                    "blocks": [
                        {
                            "type": "section",
                            "fields": [
                                {"type": "mrkdwn", "text": f"*Resource:*\n`{self.resource_name}`"},
                                {"type": "mrkdwn", "text": f"*Type:*\n{self.resource_type}"},
                                {"type": "mrkdwn", "text": f"*Metric:*\n{self.metric_name}"},
                                {"type": "mrkdwn", "text": f"*Value:*\n`{self.current_value}` (threshold: {self.threshold})"},
                            ],
                        },
                        {
                            "type": "section",
                            "text": {"type": "mrkdwn", "text": f"*Details:*\n{self.message}"},
                        },
                        {
                            "type": "context",
                            "elements": [
                                {"type": "mrkdwn", "text": f"⏰ {self.triggered_at.strftime('%Y-%m-%d %H:%M:%S UTC')}"}
                            ],
                        },
                    ],
                }
            ],
        }
