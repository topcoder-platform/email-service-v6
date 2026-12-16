# email-service-v6 — Deployment and rollback

## Production promotion

1. Review the code and configuration promoted to master. Record the currently healthy task revision and image digest before promotion. Release approval in CircleCI occurs at approve-prod before deploy-prod.
2. The production workflow builds the candidate and the deployment identity uses repository-bound OIDC. The deployer evaluates the candidate image and promotes the approved digest to ECS. Preserve the configured single-active retry-worker rollout to avoid overlapping sends.
3. Follow service events to steady state. Compare the running image digest with the approved candidate, verify the task probe and exercise a representative read or worker outcome.

## Rollback decision and verification

If the rollout fails, inspect ECS deployment events and circuit-breaker status. Confirm which revision is actually serving. If operator action is required, the release owner can restore the last healthy compatible task revision through the approved ECS release process. Recheck task health, digest and the affected business operation.

A task rollback changes executable code. Evaluate schema compatibility, secret versions and external side effects before rolling back a release that has already processed writes or events.

## References and evidence

- [Production workflow](https://github.com/topcoder-platform/email-service-v6/blob/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d/.circleci/config.yml) · [Production target selection](https://github.com/topcoder-platform/email-service-v6/blob/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d/deploy/prod.json) · [Production deployment job](https://app.circleci.com/workflow/b2d40f24-716a-4c72-8dae-d3b93aa2ddfa/job/0fae78ea-2b3e-48cb-9d5d-d8c8f05adc35) · [Merged production PR](https://github.com/topcoder-platform/email-service-v6/pull/35)
- [deploy/release.py](../deploy/release.py) · [deploy/MIGRATION.md](../deploy/MIGRATION.md)
- [Production task probe](https://github.com/topcoder-platform/email-service-v6/blob/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d/deploy/prod-healthcheck.json)
