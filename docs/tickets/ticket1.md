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
- [x] Add focused standard-library contract tests and a pull-request GitHub Actions workflow. All four contract tests and the entrypoint syntax check passed in GitHub run `51348000240`; no local test suite was run for the active Nova goal.
- [ ] Pin the exact source commit in a DavDeploy artifact-build run and verify its immutable artifact receipt before planning.
- [ ] Preserve the existing Flask app and avoid changes to the main-branch Elastic Beanstalk deployment workflow.

## Evidence and limits

- Workload contract: `docs/nova-workload.md`.
- GitHub adapter contract run: [51348000240](https://github.com/Bepoadewale/fitness-backend/actions/runs/51348000240), commit `4e65bed0`; four tests passed, including object idempotency, relational roundtrip, lease recovery, and post-commit duplicate reconciliation.
- No tests, hosted artifact build, AWS mutation, customer plan, approval, apply, or lifecycle operation has occurred.
- Actual RPO/RTO, runtime behavior, and customer lifecycle remain unverified until hosted evidence exists.
