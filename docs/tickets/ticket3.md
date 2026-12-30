# PR #3 — resolve the worker's database secret ARN

## Problem

DavDeploy's composed ECS plan gives the worker `DATABASE_HOST` and
`DATABASE_SECRET_ARN` through SSM parameters. The worker store currently reads
only a `DATABASE_SECRET` JSON environment value, so its database connection
cannot start with the selected plan's bindings.

## Change

- Resolve `DATABASE_SECRET_ARN` with the AWS Secrets Manager client when a
  direct `DATABASE_SECRET` JSON value is not present.
- Use the ECS task role credentials and region supplied by the task environment.
- Convert lookup or configuration failures into the existing fail-closed
  `WorkloadStoreUnavailable` response without exposing the secret or AWS error.
- Keep the password in Secrets Manager; SSM stores only the endpoint and ARN.

## Acceptance

- A focused contract test proves ARN lookup and fail-closed behavior.
- The hosted `Nova workload adapter` workflow passes on the final PR head,
  including unit contracts, image build and health smoke check.
- No local test suite or AWS workload execution is run for this goal.
- The follow-up remains incomplete until one hosted customer workload proves
  the database-backed job lifecycle and teardown.
