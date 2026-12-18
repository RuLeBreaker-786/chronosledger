"""Structured JSON logs + CloudWatch Embedded Metric Format (EMF).

Printing an EMF JSON line from Lambda creates real CloudWatch metrics with no extra API calls
or IAM permissions. Locally the same lines just go to stdout.
"""
import json
import os
import sys
import time

NAMESPACE = os.environ.get("METRICS_NAMESPACE", "ChronosLedger")


def log(event: str, level: str = "INFO", **fields):
    rec = {"ts": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()), "level": level, "event": event, **fields}
    print(json.dumps(rec, default=str), file=sys.stdout, flush=True)


def metrics(dimensions: dict, values: dict, unit_overrides: dict | None = None):
    unit_overrides = unit_overrides or {}
    rec = {
        "_aws": {
            "Timestamp": int(time.time() * 1000),
            "CloudWatchMetrics": [{
                "Namespace": NAMESPACE,
                "Dimensions": [list(dimensions)],
                "Metrics": [{"Name": k, "Unit": unit_overrides.get(k, "Count")} for k in values],
            }],
        },
        **dimensions,
        **values,
    }
    print(json.dumps(rec, default=str), flush=True)
