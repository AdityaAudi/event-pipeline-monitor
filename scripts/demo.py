#!/usr/bin/env python3
"""
Generate traffic and trigger alert scenarios against LocalStack.

Usage:
  python scripts/demo.py                     # full demo
  python scripts/demo.py --scenario status   # just show queue depths
  python scripts/demo.py --scenario flood    # back up a queue
  python scripts/demo.py --scenario dlq      # drop messages in DLQs
  python scripts/demo.py --scenario errors   # push high Lambda error rate
  python scripts/demo.py --scenario recovery # drain everything
"""
import json
import logging
import os
import random
import sys
import time
from datetime import datetime

import boto3
import click

log = logging.getLogger(__name__)

ENDPOINT = os.getenv("AWS_ENDPOINT_URL", "http://localhost:4566")
REGION   = os.getenv("AWS_DEFAULT_REGION", "us-east-1")
KEY      = os.getenv("AWS_ACCESS_KEY_ID", "test")
SECRET   = os.getenv("AWS_SECRET_ACCESS_KEY", "test")

C = dict(endpoint_url=ENDPOINT, region_name=REGION, aws_access_key_id=KEY, aws_secret_access_key=SECRET)

sqs = boto3.client("sqs", **C)
cw  = boto3.client("cloudwatch", **C)

QUEUES = ["order-processing-queue", "notification-queue", "analytics-ingestion-queue"]
LAMBDAS = ["order-processor", "notification-sender", "analytics-processor"]


def queue_url(name: str) -> str:
    return sqs.get_queue_url(QueueName=name)["QueueUrl"]


def send(url: str, n: int, prefix: str = "msg"):
    sent = 0
    while sent < n:
        batch = min(10, n - sent)
        sqs.send_message_batch(
            QueueUrl=url,
            Entries=[
                {
                    "Id": str(i),
                    "MessageBody": json.dumps({
                        "id": f"{prefix}-{sent+i}",
                        "ts": datetime.utcnow().isoformat(),
                        "value": random.randint(1, 1000),
                    }),
                }
                for i in range(batch)
            ],
        )
        sent += batch


def push_lambda_metrics(fn: str, invocations: int, errors: int):
    dims = [{"Name": "FunctionName", "Value": fn}]
    cw.put_metric_data(
        Namespace="AWS/Lambda",
        MetricData=[
            {"MetricName": "Invocations", "Value": float(invocations), "Unit": "Count", "Dimensions": dims, "Timestamp": datetime.utcnow()},
            {"MetricName": "Errors",      "Value": float(errors),      "Unit": "Count", "Dimensions": dims, "Timestamp": datetime.utcnow()},
            {"MetricName": "Duration",    "Value": float(random.randint(50, 2000)), "Unit": "Milliseconds", "Dimensions": dims, "Timestamp": datetime.utcnow()},
        ],
    )


def show_status():
    resp = sqs.list_queues()
    urls = resp.get("QueueUrls", [])
    print(f"\n{'Queue':<40} {'Messages':>10} {'In-flight':>10}")
    print("-" * 62)
    for url in sorted(urls):
        name = url.split("/")[-1]
        attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages", "ApproximateNumberOfMessagesNotVisible"])["Attributes"]
        print(f"{name:<40} {attrs.get('ApproximateNumberOfMessages','0'):>10} {attrs.get('ApproximateNumberOfMessagesNotVisible','0'):>10}")
    print()


def do_normal(duration: int):
    print(f"sending normal traffic for {duration}s...")
    end = time.time() + duration
    tick = 0
    while time.time() < end:
        for q, fn in zip(QUEUES, LAMBDAS):
            send(queue_url(q), random.randint(1, 8), f"normal-{tick}")
            push_lambda_metrics(fn, random.randint(5, 20), random.randint(0, 1))
        tick += 1
        time.sleep(5)
    print("done")


def do_flood():
    print("flooding order-processing-queue with 200 messages...")
    url = queue_url("order-processing-queue")
    for i in range(20):
        send(url, 10, f"flood-{i}")
    attrs = sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])["Attributes"]
    print(f"queue depth now: {attrs['ApproximateNumberOfMessages']}")
    print("wait 30s for the monitor to pick this up")


def do_dlq():
    print("sending messages to DLQs...")
    for q in QUEUES:
        try:
            url = queue_url(f"{q}-dlq")
            n = random.randint(1, 5)
            send(url, n, "failed")
            print(f"  {q}-dlq: +{n} messages")
        except Exception as e:
            print(f"  {q}-dlq: {e}")
    print("watch for CRITICAL alerts")


def do_errors():
    print("pushing 30% error rate for all Lambda functions...")
    for fn in LAMBDAS:
        push_lambda_metrics(fn, 100, 30)
        print(f"  {fn}: 30/100 errors")
    print("watch for WARNING/CRITICAL alerts")


def do_recovery():
    print("draining all queues...")
    resp = sqs.list_queues()
    for url in resp.get("QueueUrls", []):
        try:
            sqs.purge_queue(QueueUrl=url)
            print(f"  drained: {url.split('/')[-1]}")
            time.sleep(1)  # SQS purge rate limit
        except Exception as e:
            print(f"  {url.split('/')[-1]}: {e}")
    print("done — alerts should clear after next poll")


@click.command()
@click.option("--scenario", type=click.Choice(["all", "status", "normal", "flood", "dlq", "errors", "recovery"]), default="all")
@click.option("--duration", default=30, help="seconds for normal traffic scenario")
def main(scenario: str, duration: int):
    print(f"endpoint: {ENDPOINT} | region: {REGION}\n")

    try:
        if scenario == "status":
            show_status()
        elif scenario == "normal":
            do_normal(duration)
        elif scenario == "flood":
            do_flood()
        elif scenario == "dlq":
            do_dlq()
        elif scenario == "errors":
            do_errors()
        elif scenario == "recovery":
            do_recovery()
        elif scenario == "all":
            show_status()
            time.sleep(2)
            print("\n[1/5] normal traffic baseline")
            do_normal(30)
            time.sleep(5)
            print("\n[2/5] queue flood")
            do_flood()
            time.sleep(15)
            print("\n[3/5] DLQ messages")
            do_dlq()
            time.sleep(10)
            print("\n[4/5] Lambda errors")
            do_errors()
            time.sleep(10)
            print("\n[5/5] recovery")
            do_recovery()
            print("\nfull demo done — check the dashboard at http://localhost:8000")
    except KeyboardInterrupt:
        print("\ninterrupted")
    except Exception as e:
        print(f"\nerror: {e}")
        print("is LocalStack running? try: docker-compose up -d")
        sys.exit(1)


if __name__ == "__main__":
    main()
