# email-service-v6 — Authentication and authorization

## Trust decision

The business caller is a producer on an authorized topic. The worker uses its broker identity, database credentials and SendGrid credential across three distinct boundaries.

## Verification

For an authorized sample, compare the source principal, allowed operation and destination identity. Verify that stored event state and downstream credentials belong to the intended environment. Retain the policy revision and outcome. Omit credentials, raw claims and personal identifiers from audit evidence.

## References and evidence

- [src/shared/modules/kafka/msk-iam.ts](../src/shared/modules/kafka/msk-iam.ts) · [src/api/health-check/healthCheck.controller.ts](../src/api/health-check/healthCheck.controller.ts)
- [src/shared/modules/kafka/msk-iam.spec.ts](../src/shared/modules/kafka/msk-iam.spec.ts) · [src/api/health-check/healthCheck.controller.spec.ts](../src/api/health-check/healthCheck.controller.spec.ts)
- [Data flow and classification](runbook-04-data-classification.md)
