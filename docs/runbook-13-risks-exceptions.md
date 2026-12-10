# email-service-v6 — Known risks and security exceptions

## Operational risk

A process exit after provider acceptance can leave PENDING state. Check provider acceptance and correlation ID before resending. Avoid overlapping retry schedulers during recovery.

## Exception status

Formal acceptance requires the restricted Security exception register. No approval identifier, expiry or residual-risk sign-off for this scenario was established by this source review.

## Accountability

The service owner tracks mitigation and closure evidence. Security maintains any formal acceptance, affected environment and artifact, compensating control, review date and expiry. Confirm current status in that register for the audit period.

## References and evidence

- [src/shared/modules/kafka/kafka-email-orchestrator.service.ts](../src/shared/modules/kafka/kafka-email-orchestrator.service.ts) · [src/shared/modules/email-processing/sendgrid-delivery.service.ts](../src/shared/modules/email-processing/sendgrid-delivery.service.ts)
- [README.md](../README.md)
- [Vulnerability and patch management](runbook-12-vulnerability-patch-management.md)
