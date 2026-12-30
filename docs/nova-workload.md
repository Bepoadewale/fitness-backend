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

## Selected container candidate

PR #1 also adds a separate `container_app.py` entry point, leaving the
Elastic Beanstalk `app.py` and Polly file-writing service unchanged. DavDeploy
builds the container app from the pinned commit and runs the image by digest through
the supported ECS container blueprint. It listens on port 8000; `/healthz` is
a process-only liveness check, while `/readyz` checks PostgreSQL and Valkey on
demand. Keeping the liveness check independent of those services lets an idle
Aurora Serverless database pause.

The app supports DavDeploy's injected PostgreSQL, optional Valkey, private S3
bucket, and SQS settings. Cognito access tokens protect the upload, job, visit,
and Polly routes. Uploads are capped by Flask at 16 KiB, use per-user hashed
object keys and idempotency keys, and are never exposed through public URLs.
An owner can read or delete only their own upload. A durable PostgreSQL row is
written before each S3 write; retrying the same key and bytes completes a
pending write, while reusing the key with different bytes returns a conflict.

Jobs are stored in PostgreSQL before an SQS reference is sent. The worker
claims each job with a conditional database lease, writes its result once, and
acknowledges duplicate deliveries only after durable completion. Expired leases
can be reclaimed. The optional `simulate_worker_exit_once` request field is
rejected unless `DAVDEPLOY_WORKLOAD_TEST_FAILURES_ENABLED=true`; it is solely a
hosted recovery-test hook and must be disabled after that test. The job API
returns the authenticated owner's durable status and result. PostgreSQL, SQS,
S3, Cognito and Valkey are all required for the complete acceptance workload.

The web task receives the RDS-managed database secret through its ECS execution
role. The worker receives only the secret ARN through its scoped SSM parameter,
then retrieves the current password from Secrets Manager with its task role.
The database password is never stored in SSM or copied into the worker image.

The cache bounds sign-up to 3 per email and 20 total per day, confirmation to 5
per email per hour and 50 total per day, and sign-in to 10 per email per minute
and 500 total per day. Polly is limited to 5 per user per minute and 100 calls
across the app per UTC day. The hosted CI build and smoke check confirm
packaging and process liveness only; they do not prove AWS deployment,
authenticated customer operations, failure recovery, or teardown.
