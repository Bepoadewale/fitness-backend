# PR #1 — Nova customer workload adapter

## Goal

Add a pinned, self-contained Lambda application source to `fitness-backend` for the first Nova API + relational data + private file storage + asynchronous job workload. Keep the existing Flask/Elastic Beanstalk app and deployment workflow unchanged.

## Current state

- `main` contains a Flask app with in-memory user storage; it has no root Lambda `index.handler` and cannot satisfy the workload contract.
- Draft PR #1 adds `docs/nova-workload.md`; implementation and validation are pending.
- The main-branch deployment workflow targets Elastic Beanstalk. This PR uses a feature branch and does not trigger that workflow.

## Work and acceptance

- [x] Add root `index.py` for API Gateway HTTP API v2 events and SQS events. API authentication is enforced by the blueprint's AWS_IAM route.
- [x] Implement relational record read/write, private S3 object read/write/delete, and SQS-backed asynchronous jobs.
- [x] Use idempotency keys, durable job results, reclaimable leases, duplicate-delivery handling, and bounded recovery test faults.
- [x] Add focused standard-library contract tests and a pull-request GitHub Actions workflow. All five contract tests and the entrypoint syntax check passed for latest code head `08e3b222` in GitHub run `51349022335`; no local test suite was run for the active Nova goal.
- [x] Support the DynamoDB blueprint (`serverless-api-data-async-v1`) as well as Aurora, selected by `DYNAMODB_TABLE_NAME`. Seven DynamoDB contract tests cover health, record idempotency and delete, single processing, key reuse, active and expired leases, post-commit recovery and tampered messages. The DynamoDB path is the first hosted target: it needs no VPC, Aurora or Secrets Manager access, and tears down without snapshots.
- [ ] Pin the exact source commit in a DavDeploy artifact-build run and verify its immutable artifact receipt before planning.
- [ ] Preserve the existing Flask app and avoid changes to the main-branch Elastic Beanstalk deployment workflow.

## Evidence and limits

- Workload contract: `docs/nova-workload.md`.
- Initial GitHub adapter run: [51348000240](https://github.com/Bepoadewale/fitness-backend/actions/runs/51348000240), commit `4e65bed0`; four tests passed.
- Latest GitHub adapter run: [51349022335](https://github.com/Bepoadewale/fitness-backend/actions/runs/51349022335), commit `08e3b222`; syntax check and all five tests passed, including SQS message-size enforcement, object/record idempotency, lease recovery, and post-commit duplicate reconciliation.
- No tests, hosted artifact build, AWS mutation, customer plan, approval, apply, or lifecycle operation has occurred.
- Actual RPO/RTO, runtime behavior, and customer lifecycle remain unverified until hosted evidence exists.
