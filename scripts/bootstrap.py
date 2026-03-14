#!/usr/bin/env python3
"""
Set up LocalStack with the queues, lambdas, and alarms the monitor expects.
Run this once after LocalStack starts.

Resources created:
  - 3 queue pairs (main + DLQ) for order, notification, analytics pipelines
  - 3 Lambda functions as consumers
  - CloudWatch alarms for queue depth, DLQ, and Lambda errors
  - SNS topic for alarm notifications
  - DynamoDB table for monitor state
"""
import json
import logging
import os
import time
import urllib.request
import zipfile
from io import BytesIO
from pathlib import Path

import boto3
from botocore.exceptions import ClientError

logging.basicConfig(level=logging.INFO, format="%(levelname)s  %(message)s")
log = logging.getLogger(__name__)

ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
REGION = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
KEY = os.getenv("AWS_ACCESS_KEY_ID", "test")
SECRET = os.getenv("AWS_SECRET_ACCESS_KEY", "test")
ACCOUNT = "000000000000"

C = dict(endpoint_url=ENDPOINT, region_name=REGION, aws_access_key_id=KEY, aws_secret_access_key=SECRET)

sqs = boto3.client("sqs", **C)
sns = boto3.client("sns", **C)
lmb = boto3.client("lambda", **C)
cw = boto3.client("cloudwatch", **C)
ddb = boto3.client("dynamodb", **C)
iam = boto3.client("iam", **C)

PIPELINES = [
    ("order-processing-queue", "order-processor"),
    ("notification-queue", "notification-sender"),
    ("analytics-ingestion-queue", "analytics-processor"),
]


def wait_for_localstack():
    log.info("waiting for LocalStack at %s", ENDPOINT)
    for i in range(30):
        try:
            urllib.request.urlopen(f"{ENDPOINT}/_localstack/health", timeout=2)
            log.info("LocalStack ready")
            return
        except Exception:
            time.sleep(2)
    raise RuntimeError("LocalStack not ready after 60s — is it running?")


def make_lambda_zip(fn_name: str) -> bytes:
    code = f'''
import json, logging, random
logger = logging.getLogger()
logger.setLevel(logging.INFO)

def handler(event, context):
    records = event.get("Records", [])
    logger.info("processing %d records", len(records))
    # fail 10% of the time so we have something to alert on
    if random.random() < 0.1:
        raise Exception("simulated failure in {fn_name}")
    return {{"processed": len(records)}}
'''
    buf = BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("handler.py", code)
    return buf.getvalue()


def get_or_create_role() -> str:
    name = "pipeline-monitor-lambda-role"
    try:
        r = iam.create_role(
            RoleName=name,
            AssumeRolePolicyDocument=json.dumps({
                "Version": "2012-10-17",
                "Statement": [{"Effect": "Allow", "Principal": {"Service": "lambda.amazonaws.com"}, "Action": "sts:AssumeRole"}],
            }),
        )
        arn = r["Role"]["Arn"]
        log.info("created IAM role: %s", arn)
        return arn
    except ClientError as e:
        if "EntityAlreadyExists" in str(e):
            return f"arn:aws:iam::{ACCOUNT}:role/{name}"
        raise


def create_queue_pair(queue_name: str) -> tuple[str, str]:
    dlq_name = f"{queue_name}-dlq"

    try:
        dlq_url = sqs.create_queue(QueueName=dlq_name)["QueueUrl"]
        log.info("created DLQ: %s", dlq_name)
    except ClientError as e:
        if "QueueAlreadyExists" in str(e):
            dlq_url = sqs.get_queue_url(QueueName=dlq_name)["QueueUrl"]
        else:
            raise

    dlq_arn = sqs.get_queue_attributes(QueueUrl=dlq_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    try:
        queue_url = sqs.create_queue(
            QueueName=queue_name,
            Attributes={
                "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": 3}),
                "VisibilityTimeout": "30",
            },
        )["QueueUrl"]
        log.info("created queue: %s (→ DLQ after 3 failures)", queue_name)
    except ClientError as e:
        if "QueueAlreadyExists" in str(e):
            queue_url = sqs.get_queue_url(QueueName=queue_name)["QueueUrl"]
        else:
            raise

    return queue_url, dlq_url


def create_lambda(fn_name: str, role_arn: str, queue_url: str) -> str:
    queue_arn = sqs.get_queue_attributes(QueueUrl=queue_url, AttributeNames=["QueueArn"])["Attributes"]["QueueArn"]

    try:
        arn = lmb.create_function(
            FunctionName=fn_name,
            Runtime="python3.11",
            Role=role_arn,
            Handler="handler.handler",
            Code={"ZipFile": make_lambda_zip(fn_name)},
            Timeout=30,
            MemorySize=256,
        )["FunctionArn"]
        log.info("created lambda: %s", fn_name)
    except ClientError as e:
        if "ResourceConflictException" in str(e):
            arn = f"arn:aws:lambda:{REGION}:{ACCOUNT}:function:{fn_name}"
        else:
            raise

    try:
        lmb.create_event_source_mapping(EventSourceArn=queue_arn, FunctionName=fn_name, BatchSize=10, Enabled=True)
        log.info("event source mapping: %s → %s", queue_name_from_url(queue_url), fn_name)
    except ClientError as e:
        if "ResourceConflictException" not in str(e):
            log.warning("event source mapping: %s", e)

    return arn


def queue_name_from_url(url: str) -> str:
    return url.split("/")[-1]


def create_alarms(queue_name: str, fn_name: str, topic_arn: str):
    alarms = [
        dict(
            AlarmName=f"{queue_name}-depth",
            MetricName="ApproximateNumberOfMessagesVisible",
            Namespace="AWS/SQS",
            Dimensions=[{"Name": "QueueName", "Value": queue_name}],
            Period=300, EvaluationPeriods=1, Threshold=100,
            ComparisonOperator="GreaterThanThreshold", Statistic="Maximum",
            AlarmActions=[topic_arn], TreatMissingData="notBreaching",
        ),
        dict(
            AlarmName=f"{queue_name}-dlq-depth",
            MetricName="ApproximateNumberOfMessagesVisible",
            Namespace="AWS/SQS",
            Dimensions=[{"Name": "QueueName", "Value": f"{queue_name}-dlq"}],
            Period=60, EvaluationPeriods=1, Threshold=0,
            ComparisonOperator="GreaterThanThreshold", Statistic="Sum",
            AlarmActions=[topic_arn], TreatMissingData="notBreaching",
        ),
        dict(
            AlarmName=f"{fn_name}-errors",
            MetricName="Errors",
            Namespace="AWS/Lambda",
            Dimensions=[{"Name": "FunctionName", "Value": fn_name}],
            Period=300, EvaluationPeriods=1, Threshold=5,
            ComparisonOperator="GreaterThanThreshold", Statistic="Sum",
            AlarmActions=[topic_arn], TreatMissingData="notBreaching",
        ),
    ]
    for a in alarms:
        try:
            cw.put_metric_alarm(**a)
            log.info("alarm: %s", a["AlarmName"])
        except ClientError as e:
            log.warning("alarm %s: %s", a["AlarmName"], e)


def create_state_table():
    try:
        ddb.create_table(
            TableName="pipeline-monitor-state",
            KeySchema=[
                {"AttributeName": "pk", "KeyType": "HASH"},
                {"AttributeName": "sk", "KeyType": "RANGE"},
            ],
            AttributeDefinitions=[
                {"AttributeName": "pk", "AttributeType": "S"},
                {"AttributeName": "sk", "AttributeType": "S"},
            ],
            BillingMode="PAY_PER_REQUEST",
        )
        log.info("created DynamoDB table: pipeline-monitor-state")
    except ClientError as e:
        if "ResourceInUseException" not in str(e):
            raise


def write_env(queue_names: list[str], lambda_names: list[str]):
    env_path = Path(__file__).parent.parent / ".env"
    example = Path(__file__).parent.parent / ".env.example"
    existing = env_path.read_text() if env_path.exists() else (example.read_text() if example.exists() else "")
    lines = [l for l in existing.splitlines() if not l.startswith(("MONITORED_QUEUES=", "MONITORED_LAMBDAS="))]
    lines += [f"MONITORED_QUEUES={','.join(queue_names)}", f"MONITORED_LAMBDAS={','.join(lambda_names)}"]
    env_path.write_text("\n".join(lines) + "\n")
    log.info("wrote .env with %d queues, %d lambdas", len(queue_names), len(lambda_names))


def main():
    wait_for_localstack()

    role_arn = get_or_create_role()
    topic_arn = sns.create_topic(Name="pipeline-alerts")["TopicArn"]
    log.info("SNS topic: %s", topic_arn)
    create_state_table()

    all_queues, all_lambdas = [], []

    for queue_name, fn_name in PIPELINES:
        queue_url, dlq_url = create_queue_pair(queue_name)
        create_lambda(fn_name, role_arn, queue_url)
        create_alarms(queue_name, fn_name, topic_arn)
        all_queues += [queue_name, f"{queue_name}-dlq"]
        all_lambdas.append(fn_name)

    write_env(all_queues, all_lambdas)

    log.info("")
    log.info("bootstrap done!")
    log.info("  queues:  %s", ", ".join(all_queues))
    log.info("  lambdas: %s", ", ".join(all_lambdas))
    log.info("")
    log.info("start the monitor: uvicorn src.main:app --reload --port 8000")
    log.info("dashboard:         http://localhost:8000")


if __name__ == "__main__":
    main()
