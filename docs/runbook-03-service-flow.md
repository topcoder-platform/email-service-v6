# email-service-v6 — Service flow

## Processing sequence

1. Decode the bus envelope or legacy payload, validate recipients, resolve the template and persist a PENDING attempt.
2. Send to the provider, record SUCCESS or FAILED and emit a sent event for correlated accepted mail. The scheduler retries eligible FAILED rows within its window.

## Failure at the boundary

A process exit after provider acceptance can leave PENDING state. Check provider acceptance and correlation ID before resending. Avoid overlapping retry schedulers during recovery.

Count attempts by PENDING, SUCCESS and FAILED and inspect retry age. Join a case to SendGrid by correlation or provider message identifier, keeping addresses and template payloads restricted.

## References and evidence

- [src/shared/modules/kafka/kafka-email-orchestrator.service.ts](../src/shared/modules/kafka/kafka-email-orchestrator.service.ts) · [src/shared/modules/email-processing/sendgrid-delivery.service.ts](../src/shared/modules/email-processing/sendgrid-delivery.service.ts) · [src/shared/modules/email-retry/email-retry-scheduler.service.ts](../src/shared/modules/email-retry/email-retry-scheduler.service.ts)
- [L1 troubleshooting guide](runbook-09-l1-troubleshooting.md)
