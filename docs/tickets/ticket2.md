# PR #2 — durable composed container workload

## Goal

Extend the selected ECS container workload so the same pinned application can
serve authenticated data and private object operations while processing
asynchronous jobs with durable idempotency and recovery.

## Current state

- `main` was `06fffb3e6720d87a1ea23ba9fd5d42354be982e3` when this RC began.
- PR #1 added the separate Lambda adapter with private S3, records, queue
  processing, durable leases and recovery. PR #1 also added a container app
  with Cognito sign-in, Valkey rate limits, a queue route and a worker, but
  those container job records are not durable and private file routes are
  absent.
- `docs/nova-workload.md` describes both workload contracts and explicitly
  keeps Lambda separate from the selected container candidate.
- No hosted customer workload has run.

## Work and acceptance

- [x] Add a bounded authenticated private-upload API using the existing AWS
  task role, immutable user-scoped keys, idempotency, and no public URLs.
- [x] Add durable job identity, idempotent enqueue, database-backed result
  records, single-claim processing, lease expiry/recovery, and duplicate
  delivery handling.
- [x] Add a controlled one-time failure mechanism restricted to test
  acceptance, not a general user-controlled failure trigger.
- [x] Keep object size and request rate bounded; fail closed when the required
  database/cache/storage configuration is missing.
- [x] Add contract coverage for these behaviours; required hosted GitHub CI,
  container image build and health smoke check. Do not run the local test suite
  for the active Nova goal.
- [x] Keep the existing Elastic Beanstalk app and Lambda adapter behavior
  unchanged.
- [ ] After the DavDeploy container composition is released, pin this source
  commit, run one hosted workload, and record exact plan, price, apply,
  authenticated object/data/job operations, failure recovery, teardown and
  absence evidence.

## Validation and evidence

- PR #2 head `267f3a40b192ff8800a191cc3c1c636c9df6dc16` passed its final
  hosted `contract` job, including tests, Docker build and `/healthz` smoke
  check: [run 52790443650](https://github.com/Bepoadewale/fitness-backend/actions/runs/52790443650).
- Local test suites are intentionally not run for the active Nova goal.
- AWS-hosted workload validation remains pending on DavDeploy PR #968 and the
  later protected customer run.
- No AWS credential, account secret or user data may be committed.

## Boundaries and follow-up

This PR must not change the selected first workload to Lambda, deploy to AWS,
or claim lifecycle acceptance. The corresponding DavDeploy renderer, plan
policy, IAM template, pricing and teardown work is tracked in DavDeploy PR
#968. Cross-account isolation and measured recovery objectives remain separate
gates.
