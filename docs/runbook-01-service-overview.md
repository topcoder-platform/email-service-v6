# email-service-v6 — Service overview

Consumes Kafka delivery requests, persists each attempt and dispatches transactional email through SendGrid. A process-local scheduler handles eligible failed attempts.

CircleCI promotes an image digest to ECS. The production manifest identifies the service, task family and container-to-image mapping.

Reviewed against [`develop@7a5b3858`](https://github.com/topcoder-platform/email-service-v6/tree/7a5b38584531d78c26e9503f9d456938fb3f3e44) and [`master@53fe6bdd`](https://github.com/topcoder-platform/email-service-v6/tree/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d) on 10 December 2026. The release job identifies the artifact deployed for a particular run.

## Runbook

- [Architecture diagram](runbook-02-architecture.md)
- [Service flow](runbook-03-service-flow.md)
- [Data flow and classification](runbook-04-data-classification.md)
- [API and Swagger reference](runbook-05-api-reference.md)
- [Authentication and authorization](runbook-06-authentication-authorization.md)
- [Secrets and certificate management](runbook-07-secrets-certificates.md)
- [Logging and monitoring](runbook-08-logging-monitoring.md)
- [L1 troubleshooting guide](runbook-09-l1-troubleshooting.md)
- [Deployment and rollback](runbook-10-deployment-rollback.md)
- [Backup, recovery and disaster recovery](runbook-11-backup-recovery-dr.md)
- [Vulnerability and patch management](runbook-12-vulnerability-patch-management.md)
- [Known risks and security exceptions](runbook-13-risks-exceptions.md)

## References and evidence

- [README.md](../README.md) · [.nvmrc](../.nvmrc)
- [Production workflow](https://github.com/topcoder-platform/email-service-v6/blob/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d/.circleci/config.yml) · [Production target selection](https://github.com/topcoder-platform/email-service-v6/blob/53fe6bdda91cf7a92b6585aca4f00f21f3ee206d/deploy/prod.json) · [Production deployment job](https://app.circleci.com/workflow/b2d40f24-716a-4c72-8dae-d3b93aa2ddfa/job/0fae78ea-2b3e-48cb-9d5d-d8c8f05adc35) · [Merged production PR](https://github.com/topcoder-platform/email-service-v6/pull/35)
