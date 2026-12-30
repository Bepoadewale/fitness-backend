"""Create AWS SDK clients in the region assigned to the running workload."""

from __future__ import annotations

import os
from typing import Any


def client(service: str) -> Any:
    import boto3

    region = os.environ.get("AWS_REGION") or os.environ.get("AWS_DEFAULT_REGION")
    options = {"region_name": region} if region else {}
    return boto3.client(service, **options)
