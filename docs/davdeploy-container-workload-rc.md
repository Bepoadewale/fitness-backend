# DavDeploy container workload release candidate

## Goal

Make the selected container app a safe, repeatable workload for the first
DavDeploy Nova customer acceptance run. The app needs authenticated record and
private object operations, plus idempotent asynchronous work with durable
completion and recovery behavior.

## Current evidence

- Main is `06fffb3e6720d87a1ea23ba9fd5d42354be982e3`.
- `container_app.py` supports Cognito sign-in, database-backed users, Valkey
  rate limits, a simple visit counter, queue submission and a Polly response.
- `worker.py` currently logs and acknowledges messages, then increments a
  cache counter. It has no durable idempotency, result record, or lease
  recovery contract.
- PR #2 now implements the durable job and private-upload contract on
  `codex/fitness-container-composed-workload` at `267f3a40b192ff8800a191cc3c1c636c9df6dc16`.
- The hosted `contract` job passed at
  [run 52790443650](https://github.com/Bepoadewale/fitness-backend/actions/runs/52790443650),
  including the contract tests, container image build and `/healthz` smoke check.
- Follow-up PR #3 adds the worker's `DATABASE_SECRET_ARN` resolution. DavDeploy
  injects the ARN through SSM because its worker task definition is JSON text;
  the worker must use its task role to retrieve the current secret value.
- PR #3 tests and hosted CI are pending.
- The separate Lambda adapter is not the selected workload path.
- No hosted AWS workload has run.

## RC scope

Add bounded authenticated private uploads, durable database-backed job
idempotency/results, worker claim/lease/recovery and a controlled one-time
failure hook suitable for an isolated acceptance run. Keep all request sizes,
rate limits, key derivation and object access scoped to the authenticated user.
No AWS keys or public object access belong in the app.

## Validation boundary

PR #2 is merged. PR #3 is required before the selected container workload is
ready to consume the database binding. No hosted AWS workload, customer plan,
apply, authenticated operations, recovery, or teardown is established. Do not
run local test suites for this goal.
