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
the blueprint's database, safely ignores completed duplicate deliveries, and allows an
expired lease to be reclaimed. The test workload can request a one-time failure
after claim or after commit to exercise retry and partial-outcome reconciliation.

## Runtime configuration

The adapter works with either Nova blueprint and picks its store from the
variables the blueprint sets:

| Blueprint | Variables | Store |
| --- | --- | --- |
| `serverless-api-data-async-v1` | `DYNAMODB_TABLE_NAME` | One DynamoDB table keyed by `id`: records under `record#<id>`, jobs under `job#<id>`. Conditional writes enforce idempotency and leases. |
| `serverless-api-postgres-async-v1` | `DATABASE_CLUSTER_ARN`, `DATABASE_SECRET_ARN`, `DATABASE_NAME` | Aurora PostgreSQL through the Data API. |

`DYNAMODB_TABLE_NAME` wins when both are present. Both blueprints also supply
`UPLOADS_BUCKET_NAME` and `QUEUE_URL`. AWS credentials come
from the Lambda execution role. The adapter has no public database or object
access path.

These routes and operations are an executable test workload contract; they do
not claim measured recovery objectives or prove a restore. Those require
separate hosted observations.
