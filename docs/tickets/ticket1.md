# PR #1 — Nova customer workload adapter

## Goal

Add pinned workload candidates to `fitness-backend` while preserving the existing
Flask/Elastic Beanstalk app and main-branch deployment workflow. The selected
first hosted candidate is the supported ECS container path; the Lambda adapter
remains available as a separate workload contract.

## Current state

- `main` contains a Flask app with in-memory user storage; it has no root Lambda `index.handler` and cannot satisfy the workload contract.
- The Lambda adapter implements the DynamoDB and Aurora workload contracts.
- The container candidate adds a Docker image, process-only `/healthz`, on-demand `/readyz`, optional PostgreSQL/Valkey/worker integrations, and a Polly endpoint.
- The main-branch deployment workflow targets Elastic Beanstalk. This PR uses a feature branch and does not trigger that workflow.

## Work and acceptance

- [x] Add root `index.py` for API Gateway HTTP API v2 events and SQS events. API authentication is enforced by the blueprint's AWS_IAM route.
- [x] Implement relational record read/write, private S3 object read/write/delete, and SQS-backed asynchronous jobs.
- [x] Use idempotency keys, durable job results, reclaimable leases, duplicate-delivery handling, and bounded recovery test faults.
- [x] Add focused standard-library contract tests and a pull-request GitHub Actions workflow. All five contract tests and the entrypoint syntax check passed for latest code head `08e3b222` in GitHub run `51349022335`; no local test suite was run for the active Nova goal.
- [x] Support the DynamoDB blueprint (`serverless-api-data-async-v1`) as well as Aurora, selected by `DYNAMODB_TABLE_NAME`. Seven DynamoDB contract tests cover health, record idempotency and delete, single processing, key reuse, active and expired leases, post-commit recovery and tampered messages. The DynamoDB path is the first hosted target: it needs no VPC, Aurora or Secrets Manager access, and tears down without snapshots.
- [x] Add CI coverage for container-relevant changes: install test dependencies, run the adapter and container contracts, build the image, and smoke-check `/healthz`.
- [x] Use Cognito access tokens for protected container routes and enforce Polly limits in Valkey (five per user per minute and 100 total per UTC day); fail closed without identity or cache.
- [x] Add Valkey-backed limits for sign-up, confirmation, sign-in, visits, queue requests, and Polly use; fail closed if the cache is unavailable.
- [ ] Merge DavDeploy's allowlisted Polly runtime capability before claiming `/encourage` works in a hosted container.
- [ ] Build the pinned container artifact, review its saved plan and price, then run the approved hosted workload and verify health and teardown.
- [ ] Pin the exact source commit in a DavDeploy artifact-build run and verify its immutable artifact receipt before planning.
- [x] Preserve the existing Flask app and avoid changes to the main-branch Elastic Beanstalk deployment workflow.

## Evidence and limits

- Workload contract: `docs/nova-workload.md`.
- Initial GitHub adapter run: [51348000240](https://github.com/Bepoadewale/fitness-backend/actions/runs/51348000240), commit `4e65bed0`; four tests passed.
- Latest historical Lambda adapter run: [51349022335](https://github.com/Bepoadewale/fitness-backend/actions/runs/51349022335), commit `08e3b222`; syntax check and all five tests passed, including SQS message-size enforcement, object/record idempotency, lease recovery, and post-commit duplicate reconciliation.
- Container CI passed at commit `d5b4100`: 34 adapter/container tests, container image build, and `/healthz` smoke check in [run 52717972347](https://github.com/Bepoadewale/fitness-backend/actions/runs/52717972347). This validates packaging and the test contracts, not live AWS auth or Polly calls.
- No hosted container artifact build, AWS mutation, approved customer plan, apply, or lifecycle operation has occurred.
- Actual RPO/RTO, runtime behavior, and customer lifecycle remain unverified until hosted evidence exists.
