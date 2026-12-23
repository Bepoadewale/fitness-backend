# DavDeploy Nova workload adapter

This repository keeps its existing Flask/Elastic Beanstalk application. A
separate root `index.py` entry point provides the source artifact used by the
Nova API/Lambda blueprint. The adapter uses the AWS SDK supplied by the Lambda
Python runtime and does not install the repository's full Flask requirements
into the customer artifact.

## Workload contract

The API Gateway HTTP API uses AWS IAM authorization. Its Lambda handler supports:

| Request | Purpose |
| --- | --- |
| `GET /health` | Check the handler and relational Data API. |
| `POST /records`, `GET /records/{id}`, `DELETE /records/{id}` | Authenticated relational write, read, and cleanup. Writes require `Idempotency-Key`. |
| `POST /uploads`, `GET /uploads/{id}`, `DELETE /uploads/{id}` | Private S3 object write, read, and cleanup. Writes require `Idempotency-Key`; object bodies are returned through the authenticated API, never a public URL. |
| `POST /jobs`, `GET /jobs/{id}` | Enqueue an idempotent asynchronous job and observe its durable result. Enqueue requires `Idempotency-Key`. |

The same handler processes SQS events. It stores a durable lease and result in
Aurora PostgreSQL, safely ignores completed duplicate deliveries, and allows an
expired lease to be reclaimed. The test workload can request a one-time failure
after claim or after commit to exercise retry and partial-outcome reconciliation.

## Runtime configuration

The blueprint supplies `DATABASE_CLUSTER_ARN`, `DATABASE_SECRET_ARN`,
`DATABASE_NAME`, `UPLOADS_BUCKET_NAME`, and `QUEUE_URL`. AWS credentials come
from the Lambda execution role. The adapter has no public database or object
access path.

These routes and operations are an executable test workload contract; they do
not claim measured recovery objectives or prove a restore. Those require
separate hosted observations.
